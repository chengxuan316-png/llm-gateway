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
    private final Timer appendTimer;
    private final Counter appendFailures;
    private final Counter databaseFallbacks;
    private final Counter lostRecords;
    private final Counter lostMicros;
    private final Counter notDurable;
    private final Counter badLines;

    /** 计费请求是否暂停：某条计费记录日志和数据库都存不进去时暂停，到 probeAt 再探测一次 */
    private volatile boolean meteredPaused;
    private volatile long probeAtNanos;
    private final java.util.concurrent.atomic.AtomicBoolean probing = new java.util.concurrent.atomic.AtomicBoolean();

    /** 故障注入（测试用）：写库成功之后、存检查点之前执行，抛 {@link SimulatedCrash} 就当进程死在这里 */
    volatile Runnable afterDatabaseWrite = () -> {
    };

    /** 记录存在了哪里 */
    public enum Stored { JOURNAL, DATABASE, LOST }

    /** @param position 日志里的累计位置（只对 JOURNAL 有意义），用来等它落盘 */
    public record Ticket(Stored stored, long position) {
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
     * @param settledEarlier 结算成功、但记录在之前的批次里已经按待对账写库的请求：写库时顺便清掉标记
     */
    private record Batch(List<UsageRecord> records, java.util.Set<String> settledEarlier, Position end) {
    }

    @Autowired
    public UsageLogWriter(UsageLogRepository repository, GatewayProperties properties, MeterRegistry meters,
                          JsonMapper json) {
        this(repository, json, meters, Path.of(properties.quota().usageJournalDir()),
                properties.quota().usageJournalSegmentSize().toBytes(),
                properties.quota().usageJournalFsyncInterval(),
                properties.quota().usageBatchSize(), properties.quota().usageFlushInterval(),
                Path.of(properties.quota().usageLegacySpillDir()), properties.quota().usageSettleGrace(),
                properties.quota().billingProbeInterval());
    }

    UsageLogWriter(UsageLogRepository repository, JsonMapper json, MeterRegistry meters, Path journalDir,
                   long segmentBytes, Duration fsyncInterval, int batchSize, Duration idlePoll, Path legacySpillDir) {
        this(repository, json, meters, journalDir, segmentBytes, fsyncInterval, batchSize, idlePoll, legacySpillDir,
                Duration.ofSeconds(5), Duration.ofSeconds(5));
    }

    UsageLogWriter(UsageLogRepository repository, JsonMapper json, MeterRegistry meters, Path journalDir,
                   long segmentBytes, Duration fsyncInterval, int batchSize, Duration idlePoll, Path legacySpillDir,
                   Duration settleGrace, Duration probeInterval) {
        this.settleGrace = settleGrace;
        this.probeInterval = probeInterval;
        this.repository = repository;
        this.json = json;
        this.journal = new UsageJournal(journalDir, segmentBytes, fsyncInterval);
        this.checkpointFile = journalDir.resolve("checkpoint");
        this.legacySpillDir = legacySpillDir;
        this.batchSize = batchSize;
        this.idlePoll = idlePoll;
        this.position = loadCheckpoint();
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
        Gauge.builder("gateway.billing.accepting", this, w -> w.meteredPaused ? 0 : 1).register(meters);
        this.badLines = Counter.builder("gateway.usage.journal.bad.lines").register(meters);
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
    public Ticket makeDurable(Ticket ticket, UsageRecord record, Duration timeout) {
        if (ticket.stored() != Stored.JOURNAL) {
            return ticket;
        }
        try {
            if (!journal.awaitDurable(ticket.position(), timeout)) {
                notDurable.increment(); // 内容在页缓存里，进程崩溃不丢；只是断电时可能丢
            }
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
        switch (ticket.stored()) {
            case JOURNAL -> {
                try {
                    journal.append(("{\"ack\":\"" + requestId + "\",\"ok\":" + ok + "}").getBytes(StandardCharsets.UTF_8));
                } catch (RuntimeException e) {
                    log.warn("could not append the settlement result of {}: {}", requestId, e.getMessage());
                }
            }
            case DATABASE -> {
                if (ok) {
                    try {
                        repository.clearPending(List.of(requestId));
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
                try {
                    repository.saveBatch(batch.records(), batch.settledEarlier());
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
    private record Line(UsageRecord record, String ackId, boolean ackOk, Position start) {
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
                    boolean ack = startsWith(bytes, lineStart, i - lineStart, ACK_PREFIX);
                    if (!ack && recordCount >= batchSize) {
                        offset += lineStart;
                        break outer; // 这一批记录满了；后面紧跟的结果行已经一起读了
                    }
                    Line line = parse(bytes, lineStart, i - lineStart, at, ack);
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

    /** 按结算结果定 redis_pending；需要的话把批次截断在第一条还在等结果的新记录前面。 */
    private Batch settle(List<Line> lines, Position end) {
        java.util.Map<String, Boolean> results = new java.util.HashMap<>();
        for (Line line : lines) {
            if (line.ackId() != null) {
                results.putIfAbsent(line.ackId(), line.ackOk()); // 只有第一个结果算数（正常也只有一个）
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
                Boolean ok = results.get(record.requestId());
                if (ok == null && record.createdAt().isAfter(youngest)) {
                    end = line.start(); // 结果多半马上就到：这一批到此为止
                    break;
                }
                record = record.settled(ok == null || !ok);
            }
            records.add(record);
            inBatch.add(record.requestId());
        }
        java.util.Set<String> settledEarlier = new java.util.HashSet<>();
        for (Line line : lines) {
            if (line.ackId() != null && line.ackOk() && !inBatch.contains(line.ackId())
                    && !isAfter(line.start(), end)) {
                settledEarlier.add(line.ackId());
            }
        }
        return new Batch(records, settledEarlier, end);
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

    private record Ack(String ack, boolean ok) {
    }

    private Line parse(byte[] bytes, int start, int length, Position at, boolean ack) {
        if (length == 0) {
            return null;
        }
        try {
            if (ack) {
                Ack parsed = json.readValue(bytes, start, length, Ack.class);
                return new Line(null, parsed.ack(), parsed.ok(), at);
            }
            return new Line(json.readValue(bytes, start, length, UsageRecord.class), null, false, at);
        } catch (RuntimeException e) {
            // 坏行不能卡住后面所有记录：原样存到一边留给人工处理，继续往下读
            badLines.increment();
            log.error("unreadable usage record at journal segment {} offset {}, moved to bad-lines.jsonl",
                    at.seq(), at.offset(), e);
            try {
                Files.write(journal.dir().resolve("bad-lines.jsonl"),
                        (new String(bytes, start, length, StandardCharsets.UTF_8) + "\n").getBytes(StandardCharsets.UTF_8),
                        StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            } catch (IOException io) {
                log.error("could not save the unreadable line either", io);
            }
            return null;
        }
    }

    private Long nextSegment(long seq) throws IOException {
        for (long candidate : UsageJournal.segments(journal.dir())) {
            if (candidate > seq) {
                return candidate;
            }
        }
        return null;
    }

    private Position loadCheckpoint() {
        try {
            if (Files.exists(checkpointFile)) {
                String[] parts = Files.readString(checkpointFile).trim().split(" ");
                return new Position(Long.parseLong(parts[0]), Long.parseLong(parts[1]));
            }
            List<Long> segments = UsageJournal.segments(journal.dir());
            return new Position(segments.isEmpty() ? journal.activeSeq() : segments.getFirst(), 0);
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
    long lagBytes() {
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
