package com.sean.llm_gateway.quota;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import com.sean.llm_gateway.config.GatewayProperties;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import tools.jackson.databind.json.JsonMapper;

/**
 * 用量日志的异步批量写入：请求线程只把记录放进内存队列就返回，后台一个线程攒批写库。
 *
 * 为什么不在请求里直接写库：每个请求多一次数据库写入，既拖慢响应，也会在高并发时压垮数据库。
 * 攒批之后，几百条日志只需要一次插入，数据库压力降一到两个数量级。
 *
 * 攒批规则：凑满 batchSize 条，或者第一条记录已经等了 flushInterval，哪个先到就写一批。
 *
 * 用量日志就是账单，写库失败不能一丢了之。失败时分三层处理：
 *   1. 重试：指数退避重试几次（200ms、400ms、800ms），扛住数据库主从切换、网络抖动这类短暂故障
 *   2. 落盘：重试还不行，说明数据库是真挂了，把这一批写到本地文件（UsageSpillStore）
 *   3. 补写：后台线程定期检查，数据库恢复后把落盘的文件补写进去，写成功才删文件
 * 同一批可能被写两次（比如事务已提交但回包丢了，或者补写后删文件前进程崩了），
 * 由 UsageLogRepository 按 request_id 去重保证只记一次账。
 *
 * 仍然会丢数据的情况（都有指标可以告警）：
 * - 内存队列满了：为了不阻塞请求，直接丢弃，gateway.usage.dropped 计数
 * - 进程被强杀（kill -9）：队列里还没落盘的记录会丢。正常停机时 @PreDestroy 会把队列写完或落盘。
 *   要彻底解决只能把队列换成 Kafka / RocketMQ 这类持久化消息队列
 */
@Component
public class UsageLogWriter {

    private static final Logger log = LoggerFactory.getLogger(UsageLogWriter.class);

    private final UsageLogRepository repository;
    private final UsageSpillStore spillStore;
    private final BlockingQueue<UsageRecord> queue;
    private final int batchSize;
    private final Duration flushInterval;
    private final int retryAttempts;
    private final Duration retryBackoff;
    private final long replayIntervalNanos;
    private final AtomicLong dropped = new AtomicLong();
    private final AtomicLong spilledRecords = new AtomicLong();
    private final AtomicInteger pendingSpillFiles = new AtomicInteger();
    private volatile boolean running = true;
    private Thread worker;
    private long nextReplayNanos;

    public UsageLogWriter(UsageLogRepository repository, GatewayProperties properties, MeterRegistry meters,
                          JsonMapper jsonMapper) {
        GatewayProperties.Quota quota = properties.quota();
        this.repository = repository;
        this.spillStore = new UsageSpillStore(Path.of(quota.usageSpillDir()), jsonMapper);
        this.queue = new ArrayBlockingQueue<>(quota.usageQueueCapacity());
        this.batchSize = quota.usageBatchSize();
        this.flushInterval = quota.usageFlushInterval();
        this.retryAttempts = quota.usageRetryAttempts();
        this.retryBackoff = quota.usageRetryBackoff();
        this.replayIntervalNanos = quota.usageSpillReplayInterval().toNanos();
        // 队列积压说明写库跟不上；丢弃数 > 0 就该告警，因为丢的是计费数据；
        // 待补写文件数 > 0 说明数据库出过问题，余额暂时没扣，恢复后会自动补上
        Gauge.builder("gateway.usage.queue.size", queue, BlockingQueue::size).register(meters);
        Gauge.builder("gateway.usage.dropped", dropped, AtomicLong::get).register(meters);
        Gauge.builder("gateway.usage.spilled", spilledRecords, AtomicLong::get).register(meters);
        Gauge.builder("gateway.usage.spill.pending.files", pendingSpillFiles, AtomicInteger::get).register(meters);
    }

    @PostConstruct
    void start() {
        pendingSpillFiles.set(spillStore.pending().size());
        nextReplayNanos = System.nanoTime(); // 启动后第一轮就检查一次：上次停机前可能落过盘
        worker = Thread.ofVirtual().name("usage-log-writer").start(this::run);
    }

    /** 请求线程调用，永不阻塞。 */
    public void submit(UsageRecord record) {
        if (!queue.offer(record)) {
            long total = dropped.incrementAndGet();
            log.error("usage log queue full, dropped record {} for key {} (total dropped: {})",
                    record.requestId(), record.keyId(), total);
        }
    }

    public long droppedCount() {
        return dropped.get();
    }

    public int pendingSpillFiles() {
        return pendingSpillFiles.get();
    }

    private void run() {
        while (running) {
            try {
                if (System.nanoTime() - nextReplayNanos >= 0) {
                    replaySpilled();
                    nextReplayNanos = System.nanoTime() + replayIntervalNanos;
                }
                UsageRecord first = queue.poll(500, TimeUnit.MILLISECONDS);
                if (first == null) {
                    continue;
                }
                List<UsageRecord> batch = new ArrayList<>(batchSize);
                batch.add(first);
                long deadline = System.nanoTime() + flushInterval.toNanos();
                while (batch.size() < batchSize) {
                    long remaining = deadline - System.nanoTime();
                    if (remaining <= 0) {
                        break;
                    }
                    UsageRecord next = queue.poll(remaining, TimeUnit.NANOSECONDS);
                    if (next == null) {
                        break;
                    }
                    batch.add(next);
                    queue.drainTo(batch, batchSize - batch.size()); // 一次性拿走已经在排队的
                }
                write(batch);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (RuntimeException e) {
                // 后台线程不能因为一个意外异常就退出，否则之后所有用量日志都没人写了
                log.error("usage log writer loop failed, continuing", e);
            }
        }
    }

    /** 写一批：先带退避地重试，还不行就落盘。 */
    private void write(List<UsageRecord> batch) {
        if (!saveWithRetry(batch)) {
            spill(batch);
        }
    }

    private boolean saveWithRetry(List<UsageRecord> batch) {
        long backoffMillis = retryBackoff.toMillis();
        for (int attempt = 0; ; attempt++) {
            try {
                repository.saveBatch(batch);
                return true;
            } catch (RuntimeException e) {
                if (attempt >= retryAttempts) {
                    log.error("failed to write {} usage records after {} attempts: {}",
                            batch.size(), attempt + 1, e.getMessage());
                    return false;
                }
                log.warn("failed to write {} usage records (attempt {}), retrying in {}ms: {}",
                        batch.size(), attempt + 1, backoffMillis, e.getMessage());
                try {
                    Thread.sleep(backoffMillis);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    return false;
                }
                backoffMillis *= 2;
            }
        }
    }

    private void spill(List<UsageRecord> batch) {
        try {
            Path file = spillStore.spill(batch);
            spilledRecords.addAndGet(batch.size());
            pendingSpillFiles.incrementAndGet();
            log.error("database unavailable, spilled {} usage records to {}; will replay when it recovers",
                    batch.size(), file);
        } catch (RuntimeException e) {
            // 数据库和本地磁盘同时不可用：这一批只能丢了，必须告警
            long total = dropped.addAndGet(batch.size());
            log.error("could not spill {} usage records, dropped (total dropped: {})", batch.size(), total, e);
        }
    }

    /**
     * 把落盘的文件按时间顺序补写进数据库。某个文件补写失败说明数据库还没恢复，
     * 停下来等下一轮，不继续试后面的文件（保持顺序，也避免数据库没恢复时白白重试一大堆）。
     */
    void replaySpilled() {
        List<Path> files = spillStore.pending();
        for (Path file : files) {
            List<UsageRecord> records;
            try {
                records = spillStore.read(file);
            } catch (RuntimeException e) {
                Path bad = spillStore.quarantine(file);
                log.error("spilled usage file {} is unreadable, moved to {} for manual review", file, bad, e);
                continue;
            }
            try {
                int inserted = repository.saveBatch(records);
                spillStore.delete(file);
                log.info("replayed spilled usage file {}: {} records, {} newly written",
                        file.getFileName(), records.size(), inserted);
            } catch (RuntimeException e) {
                log.warn("database still unavailable, {} spilled usage files waiting: {}",
                        spillStore.pending().size(), e.getMessage());
                break;
            }
        }
        if (!files.isEmpty()) {
            pendingSpillFiles.set(spillStore.pending().size());
        }
    }

    /** 正常停机：停止后台线程，把队列里剩下的记录写完（写不进去就落盘）再退出。 */
    @PreDestroy
    void stop() throws InterruptedException {
        running = false;
        if (worker != null) {
            worker.join(Duration.ofSeconds(5));
        }
        List<UsageRecord> rest = new ArrayList<>();
        queue.drainTo(rest);
        for (int i = 0; i < rest.size(); i += batchSize) {
            write(rest.subList(i, Math.min(rest.size(), i + batchSize)));
        }
    }
}
