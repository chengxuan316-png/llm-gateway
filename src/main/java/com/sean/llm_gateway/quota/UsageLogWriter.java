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
    private final Timer appendTimer;
    private final Counter appendFailures;
    private final Counter badLines;

    private volatile Position position;
    private volatile boolean stopping;
    private Thread worker;

    /** 消费到哪里：段序号 + 段内字节偏移。 */
    record Position(long seq, long offset) {
    }

    private record Batch(List<UsageRecord> records, Position end) {
    }

    @Autowired
    public UsageLogWriter(UsageLogRepository repository, GatewayProperties properties, MeterRegistry meters,
                          JsonMapper json) {
        this(repository, json, meters, Path.of(properties.quota().usageJournalDir()),
                properties.quota().usageJournalSegmentSize().toBytes(),
                properties.quota().usageJournalFsyncInterval(),
                properties.quota().usageBatchSize(), properties.quota().usageFlushInterval(),
                Path.of(properties.quota().usageLegacySpillDir()));
    }

    UsageLogWriter(UsageLogRepository repository, JsonMapper json, MeterRegistry meters, Path journalDir,
                   long segmentBytes, Duration fsyncInterval, int batchSize, Duration idlePoll, Path legacySpillDir) {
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
        // 大于 0 必须告警：这是磁盘写不进去、真正丢了的账单
        this.appendFailures = Counter.builder("gateway.usage.journal.append.failures").register(meters);
        this.badLines = Counter.builder("gateway.usage.journal.bad.lines").register(meters);
        // 积压的字节数：数据库挂了它就涨，恢复后应该降回 0
        Gauge.builder("gateway.usage.journal.lag.bytes", this, UsageLogWriter::lagBytes).register(meters);
    }

    @PostConstruct
    void start() {
        importLegacySpill();
        worker = Thread.ofVirtual().name("usage-log-writer").start(this::run);
    }

    /**
     * 请求线程调用。返回时记录已经在本地日志里（内核页缓存），进程被强杀也不会丢。不碰数据库，不会因为数据库慢而阻塞。
     */
    public void submit(UsageRecord record) {
        long started = System.nanoTime();
        try {
            journal.append(json.writeValueAsBytes(record));
        } catch (RuntimeException e) {
            appendFailures.increment();
            log.error("could not append usage record {} for key {} (cost {} micros) to the journal: {}",
                    record.requestId(), record.keyId(), record.costMicros(), e.getMessage());
        } finally {
            appendTimer.record(System.nanoTime() - started, java.util.concurrent.TimeUnit.NANOSECONDS);
        }
    }

    private void run() {
        long backoff = 200;
        while (true) {
            try {
                Batch batch = read(position);
                if (batch.records().isEmpty()) {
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
                    repository.saveBatch(batch.records());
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
                advance(batch.end());
                if (batch.records().size() < batchSize && !stopping) {
                    // 没有积压：等一会儿攒一批再写。不等的话，持续有流量时每轮只写几条，
                    // 数据库被成千上万个小事务压着（混沌测试里吞吐因此掉了约 25%）
                    Thread.sleep(idlePoll);
                }
            } catch (InterruptedException e) {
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

    /** 从 from 开始最多读 batchSize 条完整记录。 */
    Batch read(Position from) {
        List<UsageRecord> records = new ArrayList<>();
        long seq = from.seq();
        long offset = from.offset();
        try {
            while (records.size() < batchSize) {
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
                for (int i = 0; i < length && records.size() < batchSize; i++) {
                    if (bytes[i] != '\n') {
                        continue;
                    }
                    parse(bytes, lineStart, i - lineStart, seq, offset + lineStart).ifPresent(records::add);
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
        return new Batch(records, new Position(seq, offset));
    }

    private java.util.Optional<UsageRecord> parse(byte[] bytes, int start, int length, long seq, long at) {
        if (length == 0) {
            return java.util.Optional.empty();
        }
        try {
            return java.util.Optional.of(json.readValue(bytes, start, length, UsageRecord.class));
        } catch (RuntimeException e) {
            // 坏行不能卡住后面所有记录：原样存到一边留给人工处理，继续往下读
            badLines.increment();
            log.error("unreadable usage record at journal segment {} offset {}, moved to bad-lines.jsonl", seq, at, e);
            try {
                Files.write(journal.dir().resolve("bad-lines.jsonl"),
                        (new String(bytes, start, length, StandardCharsets.UTF_8) + "\n").getBytes(StandardCharsets.UTF_8),
                        StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            } catch (IOException io) {
                log.error("could not save the unreadable line either", io);
            }
            return java.util.Optional.empty();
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
}
