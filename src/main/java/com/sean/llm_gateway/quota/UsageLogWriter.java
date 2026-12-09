package com.sean.llm_gateway.quota;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import com.sean.llm_gateway.config.GatewayProperties;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;

/**
 * 用量日志的异步批量写入：请求线程只把记录放进内存队列就返回，后台一个线程攒批写库。
 *
 * 为什么不在请求里直接写库：每个请求多一次数据库写入，既拖慢响应，也会在高并发时压垮数据库。
 * 攒批之后，几百条日志只需要一次插入，数据库压力降一到两个数量级。
 *
 * 攒批规则：凑满 batchSize 条，或者第一条记录已经等了 flushInterval，哪个先到就写一批。
 *
 * 取舍：
 * - 队列有界。满了就丢弃并记错误日志，而不是阻塞请求。计费数据丢失要能被发现（错误日志、丢弃计数），
 *   生产上可以换成 Kafka 这类持久化队列。
 * - 进程被强杀（kill -9）时，队列里还没写的记录会丢失。正常停机时 @PreDestroy 会先把队列写完。
 */
@Component
public class UsageLogWriter {

    private static final Logger log = LoggerFactory.getLogger(UsageLogWriter.class);

    private final UsageLogRepository repository;
    private final BlockingQueue<UsageRecord> queue;
    private final int batchSize;
    private final Duration flushInterval;
    private final AtomicLong dropped = new AtomicLong();
    private volatile boolean running = true;
    private Thread worker;

    public UsageLogWriter(UsageLogRepository repository, GatewayProperties properties, MeterRegistry meters) {
        this.repository = repository;
        this.queue = new ArrayBlockingQueue<>(properties.quota().usageQueueCapacity());
        this.batchSize = properties.quota().usageBatchSize();
        this.flushInterval = properties.quota().usageFlushInterval();
        // 队列积压说明写库跟不上；丢弃数 > 0 就该告警，因为丢的是计费数据
        Gauge.builder("gateway.usage.queue.size", queue, BlockingQueue::size).register(meters);
        Gauge.builder("gateway.usage.dropped", dropped, AtomicLong::get).register(meters);
    }

    @PostConstruct
    void start() {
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

    private void run() {
        while (running) {
            try {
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
            }
        }
    }

    private void write(List<UsageRecord> batch) {
        try {
            repository.saveBatch(batch);
        } catch (RuntimeException e) {
            // 数据库暂时不可用：这一批会丢失。可以改进为重试几次，或者落到本地文件之后补写
            log.error("failed to write {} usage records", batch.size(), e);
        }
    }

    /** 正常停机：停止后台线程，把队列里剩下的记录全部写完再退出。 */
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
