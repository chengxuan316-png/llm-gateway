package com.sean.llm_gateway.quota;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import com.sean.llm_gateway.config.GatewayProperties;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import tools.jackson.databind.json.JsonMapper;

/**
 * 用量日志：请求线程把记录追加进本地预写日志（{@link UsageJournal}），后台线程从日志里按顺序读出来批量写库。
 *
 * 为什么不在请求里直接写库：每个请求多一次数据库往返，既拖慢响应，也会在高并发时压垮数据库。
 * 攒批之后几百条只要一次插入：凑满一批就立刻写，凑不满就每隔 flushInterval 写一次。
 *
 * 不丢、不重：
 * - 不丢：记录先进本地文件，再写库。数据库挂多久，日志就积压多久，恢复后从断点接着写；
 *   进程被 kill -9，重启后从检查点接着读。磁盘写不进去是唯一会丢的情况，单独计数告警
 * - 不重：检查点（读到哪个段的哪个位置）只在写库成功后才前进。"写库成功、检查点还没存"时崩了，
 *   重启后会把这一批再写一遍，由 UsageLogRepository 按 request_id 去重。至少一次投递 + 幂等写入
 *
 * 这取代了原来的"内存队列 → 重试 → 落盘 → 补写"：混沌测试证明数据库挂住（而不是快速报错）时，
 * 每次重试都要等 30 秒拿连接超时，第一批要 2 分钟才落盘，这期间内存队列早就满了、开始丢记录。
 *
 * 计费的顺序（{@link UsageSettlement}）：先把记录写进日志（redis_pending 先记成 true），确认落盘后才去 Redis 结算，
 * 结算完再追加一行结算结果。写库线程看到结果才决定 redis_pending；结果迟迟不来（进程死在结算前后），
 * 过了 settleGrace 就按"待对账"写库，由对账任务补进 Redis。所以任何一步之间崩溃，账单都在，Redis 和数据库最终一致。
 *
 * 日志写不进去时：同一条记录同步写数据库（{@link #record}）；数据库也写不进去，这条账单就真的没地方存了，
 * 这时停止接收计费 key 的请求（{@link #acceptingMetered}），而不是继续提供服务、事后算不清账。
 *
 * 局限：日志在本机磁盘上。一台机器连盘一起没了，它上面还没写库的记录就没了（通常只有几百毫秒的量）；
 * 一个实例永久下线时，它目录里剩下的记录要由新实例挂载同一个目录接着写（比如 K8s StatefulSet 的持久卷）。
 */
@Component
public class UsageLogWriter {

    private static final Logger log = LoggerFactory.getLogger(UsageLogWriter.class);
    private static final int READ_CHUNK = 1 << 20;
    private static final long MAX_BACKOFF_MILLIS = 5_000;

    private final UsageLogRepository repository;
    private final JsonMapper json;
    private final UsageJournal journal;
    private final Path checkpointFile;
    private final Path legacySpillDir;
    private final int batchSize;
    private final Duration idlePoll;
    private final Duration settleGrace;
    private final Duration probeInterval;
    private final com.sean.llm_gateway.config.GatewayProperties.Journal reliability;
    /** 最老一条还没写进数据库的记录是什么时候产生的（没有积压时为 null） */
    private volatile LocalDateTime backlogSince;
    private volatile double diskUsedPercent;
    private volatile long diskCheckedAt;
    private volatile String blockedReason;
    private final Timer appendTimer;
    private final Counter appendFailures;
    private final Counter databaseFallbacks;
    private final Counter lostRecords;
    private final Counter lostMicros;
    private final Counter notDurable;
    private final Counter badLines;
    private final Counter corruptLines;
    private final Counter conflictingDuplicates;
    private final Counter corruptCheckpoints;

    /** 计费请求是否暂停：某条计费记录日志和数据库都存不进去时暂停，到 probeAt 再探测一次 */
    private volatile boolean meteredPaused;
    private volatile long probeAtNanos;
    private final java.util.concurrent.atomic.AtomicBoolean probing = new java.util.concurrent.atomic.AtomicBoolean();

    /** 故障注入（测试用）：写库成功之后、存检查点之前执行，抛 {@link SimulatedCrash} 就当进程死在这里 */
    volatile Runnable afterDatabaseWrite = () -> {
    };

    /** 账单入库后、不需要对账的那些（key → 请求 ID）：它们在 Redis 里的"已结算"标记可以删了 */
    private volatile java.util.function.Consumer<java.util.Map<Long, List<String>>> onSettledInDatabase = ids -> {
    };

    public void onSettledInDatabase(java.util.function.Consumer<java.util.Map<Long, List<String>>> callback) {
        this.onSettledInDatabase = callback;
    }

    /** 记录存在了哪里 */
    public enum Stored { JOURNAL, DATABASE, LOST }

    /**
     * @param position 日志里的累计位置（只对 JOURNAL 有意义），用来等它落盘
     * @param durable  已经确认落盘（写进数据库的也算）。STRICT 模式下没确认落盘的记录不在 Redis 结算
     */
    public record Ticket(Stored stored, long position, boolean durable) {
        public Ticket(Stored stored, long position) {
            this(stored, position, stored == Stored.DATABASE);
        }
    }

    /** 故障注入用：模拟进程在某一步被强杀 */
    static final class SimulatedCrash extends RuntimeException {
        SimulatedCrash(String where) {
            super("simulated crash " + where);
        }
    }

    static final byte[] ACK_PREFIX = "{\"ack\":".getBytes(StandardCharsets.UTF_8);

    private volatile Position position;
    private volatile boolean stopping;
    private Thread worker;

    /** 消费到哪里：段序号 + 段内字节偏移。 */
    record Position(long seq, long offset) {
    }

    /**
     * @param records 这一批要写库的记录（redis_pending 已经按结算结果定好）
     * @param settledEarlier 结算成功、但记录在之前的批次里已经按待对账写库的请求（→ 扣在哪个版本上）：写库时顺便清掉标记
     */
    private record Batch(List<UsageRecord> records, java.util.Map<String, Long> settledEarlier, Position end,
                         LocalDateTime oldest) {
    }

    @Autowired
    public UsageLogWriter(UsageLogRepository repository, GatewayProperties properties, MeterRegistry meters,
                          JsonMapper json, org.springframework.beans.factory.ObjectProvider<UsageSink> sinks) {
        this(repository, json, meters, Path.of(properties.quota().usageJournalDir()),
                properties.quota().usageJournalSegmentSize().toBytes(),
                properties.quota().usageJournalFsyncInterval(),
                properties.quota().usageBatchSize(), properties.quota().usageFlushInterval(),
                Path.of(properties.quota().usageLegacySpillDir()), properties.quota().usageSettleGrace(),
                properties.quota().billingProbeInterval(), properties.journal());
        this.sink = sinks.getIfAvailable();
    }

    /** 账单交给谁：null 表示直接写 MySQL（默认）；配置了 Kafka 就交给 Kafka（见 UsageSink） */
    private UsageSink sink;

    UsageLogWriter(UsageLogRepository repository, JsonMapper json, MeterRegistry meters, Path journalDir,
                   long segmentBytes, Duration fsyncInterval, int batchSize, Duration idlePoll, Path legacySpillDir) {
        this(repository, json, meters, journalDir, segmentBytes, fsyncInterval, batchSize, idlePoll, legacySpillDir,
                Duration.ofSeconds(5), Duration.ofSeconds(5));
    }

    UsageLogWriter(UsageLogRepository repository, JsonMapper json, MeterRegistry meters, Path journalDir,
                   long segmentBytes, Duration fsyncInterval, int batchSize, Duration idlePoll, Path legacySpillDir,
                   Duration settleGrace, Duration probeInterval) {
        this(repository, json, meters, journalDir, segmentBytes, fsyncInterval, batchSize, idlePoll, legacySpillDir,
                settleGrace, probeInterval, com.sean.llm_gateway.config.GatewayProperties.Journal.DEFAULT);
    }

    UsageLogWriter(UsageLogRepository repository, JsonMapper json, MeterRegistry meters, Path journalDir,
                   long segmentBytes, Duration fsyncInterval, int batchSize, Duration idlePoll, Path legacySpillDir,
                   Duration settleGrace, Duration probeInterval,
                   com.sean.llm_gateway.config.GatewayProperties.Journal reliability) {
        this.reliability = reliability;
        this.settleGrace = settleGrace;
        this.probeInterval = probeInterval;
        this.repository = repository;
        this.json = json;
        this.journal = new UsageJournal(journalDir, segmentBytes, fsyncInterval);
        this.checkpointFile = journalDir.resolve("checkpoint");
        this.legacySpillDir = legacySpillDir;
        this.batchSize = batchSize;
        this.idlePoll = idlePoll;
        // 追加耗时就是这套方案加在每个请求上的成本，要能看到 p99
        this.appendTimer = Timer.builder("gateway.usage.journal.append")
                .description("Time a request thread spends appending its usage record to the local journal")
                .publishPercentiles(0.5, 0.99, 0.999).register(meters);
        // 日志写不进去的次数：这些记录改为同步写库
        this.appendFailures = Counter.builder("gateway.usage.journal.append.failures").register(meters);
        this.databaseFallbacks = Counter.builder("gateway.usage.database.fallbacks")
                .description("Usage records written straight to the database because the journal failed").register(meters);
        // 大于 0 必须告警：日志和数据库都存不进去的账单。这些请求不会在 Redis 结算（预扣到期退回），所以不会多收钱
        this.lostRecords = Counter.builder("gateway.usage.lost").register(meters);
        this.lostMicros = Counter.builder("gateway.usage.lost.micros").register(meters);
        this.notDurable = Counter.builder("gateway.usage.journal.not.durable")
                .description("Records settled before fsync confirmed them (fsync slower than the wait)").register(meters);
        Gauge.builder("gateway.billing.accepting", this, w -> w.blockReason() == null ? 1 : 0).register(meters);
        // 最老一条还没写进数据库的记录等了多久：数据库挂了就涨。超过 maxBacklogAge（STRICT）暂停计费请求
        Gauge.builder("gateway.usage.journal.backlog.age.seconds", this, UsageLogWriter::backlogAgeSeconds)
                .register(meters);
        Gauge.builder("gateway.usage.journal.disk.used.percent", this, UsageLogWriter::diskUsedPercent)
                .register(meters);
        this.badLines = Counter.builder("gateway.usage.journal.bad.lines").register(meters);
        // 校验和对不上的行：磁盘或文件系统损坏。大于 0 要告警，挪到一边的行需要人工核对
        this.corruptLines = Counter.builder("gateway.usage.journal.corrupt.lines").register(meters);
        this.conflictingDuplicates = Counter.builder("gateway.usage.conflicting.duplicates")
                .description("usage records sharing a request ID with different charges, set aside for a person")
                .register(meters);
        this.corruptCheckpoints = Counter.builder("gateway.usage.journal.corrupt.checkpoints").register(meters);
        this.position = loadCheckpoint();
        // 积压的字节数：数据库挂了它就涨，恢复后应该降回 0
        Gauge.builder("gateway.usage.journal.lag.bytes", this, UsageLogWriter::lagBytes).register(meters);
    }

    @PostConstruct
    void start() {
        importLegacySpill();
        worker = Thread.ofVirtual().name("usage-log-writer").start(this::run);
    }

    /** 不关心存在哪里的调用方（不计费的记录、测试）。 */
    public void submit(UsageRecord record) {
        record(record);
    }

    /**
     * 请求线程调用。正常情况下记录追加进本地日志（内核页缓存），进程被强杀也不会丢，不碰数据库。
     *
     * 日志写不进去（磁盘满、坏了、之前 fsync 失败）：同一条记录同步写数据库，慢一点但账不丢。
     * 数据库也写不进去：返回 LOST，记录打进错误日志留作人工补录，并暂停接收计费请求。
     */
    public Ticket record(UsageRecord record) {
        long started = System.nanoTime();
        byte[] line = json.writeValueAsBytes(record);
        try {
            return new Ticket(Stored.JOURNAL, journal.append(line));
        } catch (RuntimeException e) {
            appendFailures.increment();
            log.error("could not append usage record {} to the journal, writing it to the database directly: {}",
                    record.requestId(), e.getMessage());
        } finally {
            appendTimer.record(System.nanoTime() - started, java.util.concurrent.TimeUnit.NANOSECONDS);
        }
        return writeDirectly(record, line);
    }

    private Ticket writeDirectly(UsageRecord record, byte[] line) {
        try {
            repository.saveBatch(List.of(record.settled(record.redisPending())));
            databaseFallbacks.increment();
            return new Ticket(Stored.DATABASE, 0);
        } catch (RuntimeException e) {
            lostRecords.increment();
            lostMicros.increment(record.costMicros());
            // 最后一道保险：整条记录原样打进错误日志，可以从日志里捞出来补录
            log.error("LOST usage record (journal and database both failed: {}): {}", e.getMessage(),
                    new String(line, StandardCharsets.UTF_8));
            if (record.metered()) {
                pauseMetered();
            }
            return new Ticket(Stored.LOST, 0);
        }
    }

    /**
     * 结算之前调用：等记录刷到磁盘。这样 Redis 扣了钱，就一定有落了盘的账单（断电也不丢）。
     * fsync 失败：同一条记录同步写库（按 request_id 幂等，日志里那份之后再写也不会重复）。
     */
    public Ticket makeDurable(Ticket ticket, UsageRecord record) {
        return makeDurable(ticket, record, reliability.flushTimeout());
    }

    /** STRICT：没确认落盘的记录不在 Redis 结算（交给对账）；BEST_EFFORT：照常结算，只计数 */
    public boolean strict() {
        return reliability.durability() == com.sean.llm_gateway.config.GatewayProperties.Journal.Durability.STRICT;
    }

    public Ticket makeDurable(Ticket ticket, UsageRecord record, Duration timeout) {
        if (ticket.stored() != Stored.JOURNAL) {
            return ticket;
        }
        try {
            if (journal.awaitDurable(ticket.position(), timeout)) {
                return new Ticket(Stored.JOURNAL, ticket.position(), true);
            }
            notDurable.increment(); // 内容在页缓存里，进程崩溃不丢；只是断电时可能丢
            return ticket;
        } catch (RuntimeException e) {
            log.error("fsync failed for usage record {}, writing it to the database directly: {}",
                    record.requestId(), e.getMessage());
            return writeDirectly(record, json.writeValueAsBytes(record));
        }
    }

    /**
     * Redis 结算之后调用：记下结算结果。写不进去也没关系：写库线程等不到结果，过了 settleGrace 会按待对账写库，
     * 对账任务看到 Redis 里的"已结算"标记就跳过，结果一样对，只是多一次对账。
     */
    public void settlementResult(Ticket ticket, String requestId, boolean ok) {
        settlementResult(ticket, requestId, ok, null);
    }

    /** @param version 费用扣在哪个版本的 Redis 余额上（ok 为 true 时） */
    public void settlementResult(Ticket ticket, String requestId, boolean ok, Long version) {
        switch (ticket.stored()) {
            case JOURNAL -> {
                try {
                    journal.append(("{\"ack\":\"" + requestId + "\",\"ok\":" + ok
                            + (version == null ? "" : ",\"v\":" + version) + "}").getBytes(StandardCharsets.UTF_8));
                } catch (RuntimeException e) {
                    log.warn("could not append the settlement result of {}: {}", requestId, e.getMessage());
                }
            }
            case DATABASE -> {
                if (ok && version != null) {
                    try {
                        repository.markSettled(requestId, version);
                    } catch (RuntimeException e) {
                        // 留着 redis_pending，对账任务会处理
                    }
                }
            }
            case LOST -> {
            }
        }
    }

    /**
     * 能不能接收计费 key 的请求。暂停之后每隔 probeInterval 探测一次：日志能用，或者数据库能连上（记录可以直接写库），
     * 就恢复。探测只由一个请求线程做，其它请求直接按暂停处理。
     */
    public boolean acceptingMetered() {
        String reason = blockReason();
        if (!java.util.Objects.equals(reason, blockedReason)) {
            if (reason == null) {
                log.warn("accepting metered requests again");
            } else {
                log.error("pausing metered requests: {}", reason);
            }
            blockedReason = reason;
        }
        if (reason != null && !meteredPaused) {
            return false;
        }
        if (!meteredPaused) {
            return true;
        }
        if (System.nanoTime() < probeAtNanos || !probing.compareAndSet(false, true)) {
            return false;
        }
        try {
            if (journal.probe() || repository.reachable()) {
                meteredPaused = false;
                log.warn("billing records can be stored again, accepting metered requests");
                return true;
            }
            probeAtNanos = System.nanoTime() + probeInterval.toNanos();
            return false;
        } finally {
            probing.set(false);
        }
    }

    /**
     * 为什么现在不能接计费请求（null 表示可以）。除了"账单哪里都存不进去"（{@link #pauseMetered}，要探测才恢复），
     * STRICT 模式下还有两种持续性的条件，条件消失就自动恢复：
     *   - 日志所在磁盘用到了临界值：再写下去日志会写不进去；
     *   - 最老一条没写进数据库的记录等得太久：数据库长时间不可用，越来越多的钱只记在本机磁盘上，
     *     这台机器出事就丢。暂停新的计费请求，限制风险敞口。
     */
    public String blockReason() {
        if (meteredPaused) {
            return "usage records cannot be stored anywhere";
        }
        if (!strict()) {
            return null;
        }
        if (diskUsedPercent() >= reliability.diskCriticalThreshold()) {
            return "journal disk is " + Math.round(diskUsedPercent()) + "% full";
        }
        if (backlogAgeSeconds() > reliability.maxBacklogAge().toSeconds()) {
            return "oldest usage record waiting for the database is " + Math.round(backlogAgeSeconds()) + "s old";
        }
        return null;
    }

    public double backlogAgeSeconds() {
        LocalDateTime since = backlogSince;
        return since == null ? 0 : Math.max(0, Duration.between(since, LocalDateTime.now()).toMillis() / 1000.0);
    }

    /** 日志所在文件系统用了百分之多少；最多 5 秒查一次 */
    double diskUsedPercent() {
        long now = System.nanoTime();
        if (now - diskCheckedAt > 5_000_000_000L || diskCheckedAt == 0) {
            try {
                java.nio.file.FileStore store = Files.getFileStore(journal.dir());
                long total = store.getTotalSpace();
                double used = total == 0 ? 0 : 100.0 * (total - store.getUsableSpace()) / total;
                if (used >= reliability.diskWarningThreshold() && diskUsedPercent < reliability.diskWarningThreshold()) {
                    log.warn("usage journal disk is {}% full (warning at {}%, metered requests pause at {}%)",
                            Math.round(used), reliability.diskWarningThreshold(), reliability.diskCriticalThreshold());
                }
                diskUsedPercent = used;
            } catch (IOException e) {
                log.warn("could not read the free space of the journal disk: {}", e.getMessage());
            }
            diskCheckedAt = now;
        }
        return diskUsedPercent;
    }

    /** 测试用：把磁盘用量和积压时间设成指定值 */
    void simulateForTest(double diskUsed, LocalDateTime backlog) {
        diskUsedPercent = diskUsed;
        diskCheckedAt = Long.MAX_VALUE / 2;
        backlogSince = backlog;
        backlogFrozenForTest = backlog != null;
    }

    private volatile boolean backlogFrozenForTest;

    private void pauseMetered() {
        if (!meteredPaused) {
            log.error("pausing metered requests: usage records cannot be stored anywhere");
        }
        probeAtNanos = System.nanoTime() + probeInterval.toNanos();
        meteredPaused = true;
    }

    private void run() {
        long backoff = 200;
        while (true) {
            try {
                Batch batch = read(position);
                if (!backlogFrozenForTest) {
                    backlogSince = batch.oldest();
                }
                if (batch.records().isEmpty() && batch.settledEarlier().isEmpty()) {
                    if (!batch.end().equals(position)) {
                        advance(batch.end()); // 跳过了坏行、或读完了一个旧段
                        continue;
                    }
                    if (stopping) {
                        return;
                    }
                    Thread.sleep(idlePoll);
                    continue;
                }
                List<UsageRecord> records;
                try {
                    records = withoutConflictingDuplicates(batch);
                } catch (UncheckedIOException e) {
                    // 冲突的记录挪不出去：不能推进检查点（推进了它们就既不在库里、也不在隔离文件里），稍后整批重试
                    log.error("could not set aside conflicting usage records, retrying in {}ms: {}", backoff, e.getMessage());
                    if (stopping) {
                        return;
                    }
                    Thread.sleep(backoff);
                    backoff = Math.min(backoff * 2, MAX_BACKOFF_MILLIS);
                    continue;
                }
                try {
                    if (sink == null) {
                        UsageLogRepository.Saved saved = repository.saveBatch(records, batch.settledEarlier());
                        onSettledInDatabase.accept(saved.settledNow());
                    } else {
                        sink.write(records, batch.settledEarlier()); // 消费者写库之后再清 Redis 标记
                    }
                } catch (RuntimeException e) {
                    // 数据库不可用：记录还在日志里，什么都不会丢，等一会儿从同一个位置重试
                    log.warn("failed to write {} usage records, retrying in {}ms ({} bytes waiting in the journal): {}",
                            batch.records().size(), backoff, lagBytes(), e.getMessage());
                    if (stopping) {
                        return;
                    }
                    Thread.sleep(backoff);
                    backoff = Math.min(backoff * 2, MAX_BACKOFF_MILLIS);
                    continue;
                }
                backoff = 200;
                afterDatabaseWrite.run();
                advance(batch.end());
                if (batch.records().size() < batchSize && !stopping) {
                    // 没有积压：等一会儿攒一批再写。不等的话，持续有流量时每轮只写几条，
                    // 数据库被成千上万个小事务压着（混沌测试里吞吐因此掉了约 25%）
                    Thread.sleep(idlePoll);
                }
            } catch (InterruptedException | SimulatedCrash e) {
                Thread.currentThread().interrupt();
                return;
            } catch (RuntimeException e) {
                // 后台线程不能因为一个意外异常就退出，否则之后所有用量日志都没人写了
                log.error("usage log writer loop failed, continuing", e);
                try {
                    Thread.sleep(backoff);
                } catch (InterruptedException interrupted) {
                    return;
                }
            }
        }
    }

    /** 写库成功之后才前进：先存检查点，再删掉已经完全消费的段。 */
    private void advance(Position to) {
        saveCheckpoint(to);
        position = to;
        try {
            for (long seq : UsageJournal.segments(journal.dir())) {
                if (seq < to.seq()) {
                    Files.deleteIfExists(journal.file(seq));
                }
            }
        } catch (IOException e) {
            log.warn("could not delete consumed journal segments: {}", e.getMessage());
        }
    }

    /** 日志里的一行：一条用量记录，或者一条结算结果。start 是这一行开头的位置，截断批次时用 */
    private record Line(UsageRecord record, String ackId, boolean ackOk, Long ackVersion, Position start) {
    }

    /**
     * 从 from 开始最多读 batchSize 条完整记录（结算结果行不算数），再按结算结果定好每条记录的 redis_pending。
     *
     * 等结算结果：记录写进日志之后才去 Redis 结算，结果行紧跟在后面。读到一条"等结算"的记录、这一批里却没有它的结果，
     * 而它又还很新（不到 settleGrace），这一批就在它前面截断，下一轮再读：多数时候结果几毫秒后就到了。
     * 超过 settleGrace 还没有结果（进程死在结算前后），就按待对账写库。
     */
    Batch read(Position from) {
        List<Line> lines = new ArrayList<>();
        int recordCount = 0;
        long seq = from.seq();
        long offset = from.offset();
        try {
            outer:
            while (true) {
                if (!Files.exists(journal.file(seq))) {
                    Long next = nextSegment(seq);
                    if (next == null) {
                        break;
                    }
                    seq = next;
                    offset = 0;
                    continue;
                }
                long end = journal.readableEnd(seq);
                if (offset >= end) {
                    if (seq == journal.activeSeq()) {
                        break; // 读到最新了
                    }
                    Long next = nextSegment(seq);
                    if (next == null) {
                        break;
                    }
                    seq = next;
                    offset = 0;
                    continue;
                }
                ByteBuffer chunk = ByteBuffer.allocate((int) Math.min(READ_CHUNK, end - offset));
                try (FileChannel channel = FileChannel.open(journal.file(seq), StandardOpenOption.READ)) {
                    while (chunk.hasRemaining() && channel.read(chunk, offset + chunk.position()) > 0) {
                        // 读满这一块
                    }
                }
                byte[] bytes = chunk.array();
                int length = chunk.position();
                int lineStart = 0;
                for (int i = 0; i < length; i++) {
                    if (bytes[i] != '\n') {
                        continue;
                    }
                    Position at = new Position(seq, offset + lineStart);
                    UsageJournal.Payload payload = UsageJournal.unframe(bytes, lineStart, i - lineStart);
                    boolean ack = payload.valid() && startsWith(bytes, payload.start(), payload.length(), ACK_PREFIX);
                    if (!ack && recordCount >= batchSize) {
                        offset += lineStart;
                        break outer; // 这一批记录满了；后面紧跟的结果行已经一起读了
                    }
                    Line line = i == lineStart ? null : payload.valid()
                            ? parse(bytes, payload.start(), payload.length(), at, ack)
                            : setAside(bytes, lineStart, i - lineStart, at, corruptLines, "checksum mismatch");
                    if (line != null) {
                        lines.add(line);
                        if (line.record() != null) {
                            recordCount++;
                        }
                    }
                    lineStart = i + 1;
                }
                offset += lineStart;
                if (lineStart == 0 && offset + length >= end) {
                    // 段末尾没有换行的半行：上次进程死在写这一行的时候。正在写的段不会出现（只读到完整写入的位置）
                    log.warn("skipping {} bytes of a torn last line in journal segment {}", end - offset, seq);
                    offset = end;
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return settle(lines, new Position(seq, offset));
    }

    private static LocalDateTime oldestOf(List<Line> lines) {
        for (Line line : lines) {
            if (line.record() != null) {
                return line.record().createdAt();
            }
        }
        return null;
    }

    /** 按结算结果定 redis_pending；需要的话把批次截断在第一条还在等结果的新记录前面。 */
    private Batch settle(List<Line> lines, Position end) {
        java.util.Map<String, Line> results = new java.util.HashMap<>();
        for (Line line : lines) {
            if (line.ackId() != null) {
                results.putIfAbsent(line.ackId(), line); // 只有第一个结果算数（正常也只有一个）
            }
        }
        LocalDateTime youngest = LocalDateTime.now().minus(settleGrace);
        List<UsageRecord> records = new ArrayList<>();
        java.util.Set<String> inBatch = new java.util.HashSet<>();
        for (Line line : lines) {
            UsageRecord record = line.record();
            if (record == null) {
                continue;
            }
            if (record.awaitSettle()) {
                Line result = results.get(record.requestId());
                if (result == null && record.createdAt().isAfter(youngest)) {
                    end = line.start(); // 结果多半马上就到：这一批到此为止
                    break;
                }
                boolean ok = result != null && result.ackOk() && result.ackVersion() != null;
                record = record.settled(!ok, ok ? result.ackVersion() : null);
            }
            records.add(record);
            inBatch.add(record.requestId());
        }
        java.util.Map<String, Long> settledEarlier = new java.util.HashMap<>();
        for (Line line : lines) {
            if (line.ackId() != null && line.ackOk() && line.ackVersion() != null && !inBatch.contains(line.ackId())
                    && !isAfter(line.start(), end)) {
                settledEarlier.put(line.ackId(), line.ackVersion());
            }
        }
        return new Batch(records, settledEarlier, end, oldestOf(lines));
    }

    private static boolean isAfter(Position a, Position b) {
        return a.seq() > b.seq() || (a.seq() == b.seq() && a.offset() >= b.offset());
    }

    private static boolean startsWith(byte[] bytes, int start, int length, byte[] prefix) {
        if (length < prefix.length) {
            return false;
        }
        for (int i = 0; i < prefix.length; i++) {
            if (bytes[start + i] != prefix[i]) {
                return false;
            }
        }
        return true;
    }

    private record Ack(String ack, boolean ok, Long v) {
    }

    private Line parse(byte[] bytes, int start, int length, Position at, boolean ack) {
        if (length == 0) {
            return null;
        }
        try {
            if (ack) {
                Ack parsed = json.readValue(bytes, start, length, Ack.class);
                return new Line(null, parsed.ack(), parsed.ok(), parsed.v(), at);
            }
            return new Line(json.readValue(bytes, start, length, UsageRecord.class), null, false, null, at);
        } catch (RuntimeException e) {
            return setAside(bytes, start, length, at, badLines, e.getMessage());
        }
    }

    /**
     * 同一批里同一个 request_id 出现多次：计费内容相同的只留一条（saveBatch 也会这样做）；计费内容不同的不知道哪条对，
     * 全部挪到 conflicting-duplicates.jsonl 留给人工处理、计数告警，其余照常写。
     * 不挪走的话 saveBatch 每次都拒绝这一批，写库线程从同一个位置无限重试，后面的账单全部卡住。
     */
    private List<UsageRecord> withoutConflictingDuplicates(Batch batch) {
        UsageLogRepository.Deduped deduped = UsageLogRepository.dedupe(batch.records());
        if (deduped.conflicts().isEmpty() || batch.end().equals(parkedThrough)) {
            return deduped.kept(); // 没有冲突；或者这一批的冲突上一轮已经挪出去了（写库失败在重试）
        }
        // 先确认落盘，再算挪走：写不进、刷不下去都抛出去，调用方不推进检查点
        StringBuilder lines = new StringBuilder();
        for (UsageRecord r : deduped.conflicts()) {
            lines.append(json.writeValueAsString(r)).append('\n');
        }
        try (java.nio.channels.FileChannel file = java.nio.channels.FileChannel.open(
                journal.dir().resolve("conflicting-duplicates.jsonl"),
                StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.APPEND)) {
            java.nio.ByteBuffer bytes = java.nio.ByteBuffer.wrap(lines.toString().getBytes(StandardCharsets.UTF_8));
            while (bytes.hasRemaining()) {
                file.write(bytes);
            }
            file.force(true);
        } catch (IOException io) {
            throw new UncheckedIOException(io);
        }
        parkedThrough = batch.end();
        conflictingDuplicates.increment(deduped.conflicts().size());
        log.error("{} usage records share a request ID but disagree on the charge; moved to conflicting-duplicates.jsonl: {}",
                deduped.conflicts().size(), deduped.conflicts().stream().map(UsageRecord::requestId).distinct().toList());
        return deduped.kept();
    }

    /** 冲突记录已经挪出去的那一批的结束位置：写库失败重试同一批时不重复挪 */
    private Position parkedThrough;

    /** 坏行不能卡住后面所有记录：原样存到一边留给人工处理，继续往下读 */
    private Line setAside(byte[] bytes, int start, int length, Position at, Counter counter, String why) {
        counter.increment();
        log.error("unusable line at journal segment {} offset {} ({}), moved to bad-lines.jsonl",
                at.seq(), at.offset(), why);
        try {
            Files.write(journal.dir().resolve("bad-lines.jsonl"),
                    (new String(bytes, start, length, StandardCharsets.UTF_8) + "\n").getBytes(StandardCharsets.UTF_8),
                    StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException io) {
            log.error("could not save the unusable line either", io);
        }
        return null;
    }

    private Long nextSegment(long seq) throws IOException {
        for (long candidate : UsageJournal.segments(journal.dir())) {
            if (candidate > seq) {
                return candidate;
            }
        }
        return null;
    }

    /**
     * 检查点损坏（内容不是"段号 偏移"、指向的段比现存最老的段还旧、偏移是负数）：不猜，从现存最老的段开头重放。
     * 重放到的记录如果已经写过库，按 request_id 跳过；所以检查点坏了只多花一点时间，不会丢账、不会重复记账。
     */
    private Position loadCheckpoint() {
        try {
            List<Long> segments = UsageJournal.segments(journal.dir());
            Position oldest = new Position(segments.isEmpty() ? journal.activeSeq() : segments.getFirst(), 0);
            if (!Files.exists(checkpointFile)) {
                return oldest;
            }
            String content = Files.readString(checkpointFile, StandardCharsets.UTF_8).trim();
            try {
                String[] parts = content.split(" ");
                Position saved = new Position(Long.parseLong(parts[0]), Long.parseLong(parts[1]));
                if (parts.length != 2 || saved.offset() < 0 || saved.seq() < oldest.seq()) {
                    throw new IllegalArgumentException("out of range");
                }
                return saved;
            } catch (RuntimeException e) {
                corruptCheckpoints.increment();
                log.error("usage journal checkpoint '{}' is unusable ({}), replaying from the oldest segment {}; "
                        + "records already in the database are skipped by request_id", content, e.getMessage(),
                        oldest.seq());
                return oldest;
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** 原子写检查点：先写临时文件、fsync，再重命名。崩在中间只会留下旧的检查点，最多重放一批。 */
    private void saveCheckpoint(Position to) {
        try {
            Path tmp = checkpointFile.resolveSibling("checkpoint.tmp");
            try (FileChannel channel = FileChannel.open(tmp, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                    StandardOpenOption.TRUNCATE_EXISTING)) {
                channel.write(StandardCharsets.UTF_8.encode(to.seq() + " " + to.offset()));
                channel.force(false);
            }
            Files.move(tmp, checkpointFile, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** 还没写进数据库的字节数（日志积压）。 */
    public long lagBytes() {
        try {
            Position at = position;
            long total = 0;
            for (long seq : UsageJournal.segments(journal.dir())) {
                if (seq >= at.seq()) {
                    total += journal.readableEnd(seq) - (seq == at.seq() ? at.offset() : 0);
                }
            }
            return total;
        } catch (IOException e) {
            return -1;
        }
    }

    /** 旧版本的"落盘文件"：升级后第一次启动时导入日志，之后由日志统一写库。 */
    private void importLegacySpill() {
        if (!Files.isDirectory(legacySpillDir)) {
            return;
        }
        try (Stream<Path> files = Files.list(legacySpillDir)) {
            for (Path file : files.filter(p -> p.toString().endsWith(".jsonl")).sorted().toList()) {
                int count = 0;
                for (String line : Files.readAllLines(file, StandardCharsets.UTF_8)) {
                    if (!line.isBlank()) {
                        journal.append(line.getBytes(StandardCharsets.UTF_8));
                        count++;
                    }
                }
                journal.fsync();
                Files.delete(file);
                log.info("imported {} usage records from legacy spill file {}", count, file);
            }
        } catch (IOException e) {
            log.error("could not import legacy spill files from {}", legacySpillDir, e);
        }
    }

    /** 正常停机：给后台线程几秒把积压写完；写不完的留在日志里，下次启动接着写。 */
    @PreDestroy
    void stop() throws InterruptedException {
        stopping = true;
        if (worker != null) {
            worker.join(Duration.ofSeconds(5));
            worker.interrupt();
            worker.join(Duration.ofSeconds(1));
        }
        journal.close();
    }

    /** 测试用：模拟 kill -9。 */
    void crashForTest() throws IOException {
        if (worker != null) {
            worker.interrupt();
            try {
                worker.join(Duration.ofSeconds(2));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        journal.abandonForTest();
    }

    Position position() {
        return position;
    }

    UsageJournal journal() {
        return journal;
    }
}
