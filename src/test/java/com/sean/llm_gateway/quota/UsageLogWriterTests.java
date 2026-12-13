package com.sean.llm_gateway.quota;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.dao.DataAccessResourceFailureException;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import tools.jackson.databind.json.JsonMapper;

/**
 * 用量日志：先进本地预写日志，再写库。不需要真数据库：用一个可以随时"挂掉"的假仓库。
 *
 * 混沌测试里复现过的两种丢账单，这里各有一个对应的测试：
 * 进程被 kill -9（内存队列里的记录丢失），数据库挂住超过两分钟（内存队列写满后开始丢弃）。
 */
class UsageLogWriterTests {

    @TempDir
    Path dir;

    private final FlakyRepository repository = new FlakyRepository();
    private final JsonMapper json = JsonMapper.builder().build();
    private final List<UsageLogWriter> writers = new ArrayList<>();

    @AfterEach
    void stopWriters() throws Exception {
        for (UsageLogWriter writer : writers) {
            try {
                writer.stop();
            } catch (RuntimeException ignored) {
                // 已经"崩溃"的实例
            }
        }
    }

    @Test
    void recordsReachTheDatabase() throws Exception {
        UsageLogWriter writer = start(1 << 20);
        List<UsageRecord> records = records(250);
        records.forEach(writer::submit);

        await(() -> repository.saved.size() == 250);
        assertThat(new ArrayList<>(repository.saved.keySet()))
                .as("in the order they were appended")
                .containsExactlyElementsOf(records.stream().map(UsageRecord::requestId).toList());
    }

    @Test
    void killDashNineLosesNothing() throws Exception {
        repository.down = true; // 记录全部还没写库
        UsageLogWriter writer = start(1 << 20);
        List<UsageRecord> records = records(300);
        records.forEach(writer::submit);
        writer.crashForTest(); // 不刷盘、不写检查点、不做任何收尾

        repository.down = false;
        start(1 << 20); // 同一个目录上"重启"

        await(() -> repository.saved.size() == 300);
        assertThat(repository.billedMicros.get()).isEqualTo(300 * 13);
    }

    @Test
    void aLongDatabaseOutageOnlyDelaysRecords() throws Exception {
        repository.down = true;
        UsageLogWriter writer = start(64 * 1024); // 小段，顺便覆盖换段
        List<UsageRecord> records = records(20_000); // 旧实现的内存队列只有 1 万
        records.forEach(writer::submit);
        Thread.sleep(300);
        assertThat(repository.saved).isEmpty();
        assertThat(writer.lagBytes()).isPositive();

        repository.down = false;
        await(() -> repository.saved.size() == 20_000);
        assertThat(repository.billedMicros.get()).isEqualTo(20_000 * 13);
        await(() -> writer.lagBytes() == 0);
        await(() -> segmentFiles().size() == 1); // 消费完的段都删掉了，只剩正在写的那个
    }

    @Test
    void aCrashAfterTheDatabaseWriteReplaysTheBatchButChargesOnce() throws Exception {
        UsageLogWriter writer = start(1 << 20);
        records(50).forEach(writer::submit);
        await(() -> repository.saved.size() == 50);
        writer.crashForTest();
        // "写库成功、检查点还没存"时崩了：退回到上一个检查点
        Files.deleteIfExists(dir.resolve("checkpoint"));

        start(1 << 20);
        await(() -> repository.calls.get() >= 2);
        Thread.sleep(200);
        assertThat(repository.saved).hasSize(50);
        assertThat(repository.billedMicros.get()).isEqualTo(50 * 13);
    }

    @Test
    void aTornLastLineFromACrashIsSkippedAndABadLineIsSetAside() throws Exception {
        UsageLogWriter writer = start(1 << 20);
        repository.down = true;
        UsageRecord good = record();
        writer.submit(good);
        writer.crashForTest();
        // 进程死在写一行的中间；另外有人手工改坏了一行
        Path segment = segmentFiles().getLast();
        Files.writeString(segment, "{not json\n{\"requestId\":\"torn", StandardOpenOption.APPEND);

        repository.down = false;
        UsageLogWriter restarted = start(1 << 20);
        UsageRecord after = record();
        restarted.submit(after);

        await(() -> repository.saved.containsKey(after.requestId()));
        assertThat(repository.saved).containsKeys(good.requestId(), after.requestId()).hasSize(2);
        assertThat(Files.readString(dir.resolve("bad-lines.jsonl"))).isEqualTo("{not json\n");
    }

    @Test
    void copiesOfOneRequestThatDisagreeOnTheChargeAreSetAsideAndDoNotBlockTheJournal() throws Exception {
        // 写库会拒绝这样的一批（UsageLogRepository.dedupe）：不挪走的话写库线程从同一个位置无限重试
        repository.down = true;
        UsageLogWriter writer = start(1 << 20);
        UsageRecord bill = record();
        UsageRecord sameIdOtherCost = new UsageRecord(bill.requestId(), 7, true, "gpt-test", "stub", false, 200, "OK",
                3, 1, false, 999, 120, 450, LocalDateTime.of(2026, 12, 10, 20, 0));
        UsageRecord twice = record();
        writer.submit(bill);
        writer.submit(sameIdOtherCost);
        writer.submit(twice);
        writer.submit(twice);
        repository.down = false;

        UsageRecord after = record();
        writer.submit(after);
        await(() -> repository.saved.containsKey(after.requestId()));
        assertThat(repository.saved).containsOnlyKeys(twice.requestId(), after.requestId());
        assertThat(repository.billedMicros.get()).as("the duplicate is billed once").isEqualTo(2 * 13);
        List<String> parked = Files.readAllLines(dir.resolve("conflicting-duplicates.jsonl"));
        assertThat(parked).hasSize(2).allMatch(line -> line.contains(bill.requestId()));
    }

    @Test
    void ifTheConflictingRecordsCannotBeSetAsideTheCheckpointStaysWhereItIs() throws Exception {
        // 改之前：隔离文件写不进只打日志，检查点照样推进；重启后冲突记录既不在库里，也不在隔离文件里
        Files.createDirectories(dir.resolve("conflicting-duplicates.jsonl")); // 占住文件名：写入必然失败
        repository.down = true;
        UsageLogWriter writer = start(1 << 20);
        UsageRecord bill = record();
        UsageRecord sameIdOtherCost = new UsageRecord(bill.requestId(), 7, true, "gpt-test", "stub", false, 200, "OK",
                3, 1, false, 999, 120, 450, LocalDateTime.of(2026, 12, 10, 20, 0));
        UsageRecord other = record();
        writer.submit(bill);
        writer.submit(sameIdOtherCost);
        writer.submit(other);
        repository.down = false;

        Thread.sleep(500);
        assertThat(repository.saved).as("the whole batch waits").isEmpty();
        writer.crashForTest();

        Files.delete(dir.resolve("conflicting-duplicates.jsonl")); // 磁盘好了；重启
        start(1 << 20);
        await(() -> repository.saved.containsKey(other.requestId()));
        assertThat(repository.saved).containsOnlyKeys(other.requestId());
        assertThat(Files.readAllLines(dir.resolve("conflicting-duplicates.jsonl")))
                .hasSize(2).allMatch(line -> line.contains(bill.requestId()));
    }

    @Test
    void retryingADatabaseWriteDoesNotSetTheSameConflictsAsideTwice() throws Exception {
        repository.down = true;
        UsageLogWriter writer = start(1 << 20);
        UsageRecord bill = record();
        writer.submit(bill);
        writer.submit(new UsageRecord(bill.requestId(), 7, true, "gpt-test", "stub", false, 200, "OK",
                3, 1, false, 999, 120, 450, LocalDateTime.of(2026, 12, 10, 20, 0)));
        UsageRecord other = record();
        writer.submit(other);
        await(() -> repository.calls.get() >= 3); // 数据库挂着：同一批已经重试了几次
        repository.down = false;
        await(() -> repository.saved.containsKey(other.requestId()));
        assertThat(Files.readAllLines(dir.resolve("conflicting-duplicates.jsonl"))).hasSize(2);
    }

    @Test
    void legacySpillFilesAreImported() throws Exception {
        Path legacy = dir.resolveSibling(dir.getFileName() + "-legacy");
        Files.createDirectories(legacy);
        UsageRecord old = record();
        Files.writeString(legacy.resolve("usage-0000000000001-abcd.jsonl"),
                new String(json.writeValueAsBytes(old), StandardCharsets.UTF_8) + "\n");

        UsageLogWriter writer = new UsageLogWriter(repository, json, new SimpleMeterRegistry(), dir, 1 << 20,
                Duration.ofMillis(10), 100, Duration.ofMillis(20), legacy);
        writers.add(writer);
        writer.start();

        await(() -> repository.saved.containsKey(old.requestId()));
        assertThat(legacy).isEmptyDirectory();
    }

    @Test
    void twoInstancesCannotShareAJournal() {
        start(1 << 20);
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> start(1 << 20))
                .hasMessageContaining("used by another gateway process");
    }

    // ---------------------------------------------------------------- helpers

    private UsageLogWriter start(long segmentBytes) {
        UsageLogWriter writer = new UsageLogWriter(repository, json, new SimpleMeterRegistry(), dir, segmentBytes,
                Duration.ofMillis(10), 100, Duration.ofMillis(20), dir.resolve("no-legacy"));
        writers.add(writer);
        writer.start();
        return writer;
    }

    private List<Path> segmentFiles() {
        try (var files = Files.list(dir)) {
            return files.filter(p -> p.getFileName().toString().startsWith(UsageJournal.PREFIX)).sorted().toList();
        } catch (java.io.IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
    }

    private static List<UsageRecord> records(int count) {
        List<UsageRecord> records = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            records.add(record());
        }
        return records;
    }

    private static UsageRecord record() {
        return new UsageRecord(UUID.randomUUID().toString(), 7, true, "gpt-test", "stub", false, 200, "OK",
                3, 1, false, 13, 120, 450, LocalDateTime.of(2026, 12, 10, 20, 0, 0, 123_000_000));
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 10_000;
        while (!condition.getAsBoolean()) {
            if (System.currentTimeMillis() > deadline) {
                throw new AssertionError("condition not met within 10s");
            }
            Thread.sleep(10);
        }
    }

    /** 假仓库：可以让它挂掉；和真仓库一样按 request_id 去重。 */
    static final class FlakyRepository extends UsageLogRepository {
        volatile boolean down;
        final AtomicInteger calls = new AtomicInteger();
        final AtomicInteger billedMicros = new AtomicInteger();
        final Map<String, UsageRecord> saved = java.util.Collections.synchronizedMap(new LinkedHashMap<>());

        FlakyRepository() {
            super(null, null);
        }

        @Override
        public Saved saveBatch(List<UsageRecord> batch, java.util.Map<String, Long> settledEarlier) {
            calls.incrementAndGet();
            if (down) {
                throw new DataAccessResourceFailureException("database is down");
            }
            clearPending(settledEarlier.keySet());
            int fresh = 0;
            for (UsageRecord r : batch) {
                if (saved.putIfAbsent(r.requestId(), r) == null) {
                    fresh++;
                    billedMicros.addAndGet((int) r.costMicros());
                }
            }
            return new Saved(fresh, java.util.Map.of());
        }

        void clearPending(java.util.Collection<String> requestIds) {
            if (down) {
                throw new DataAccessResourceFailureException("database is down");
            }
            for (String id : requestIds) {
                saved.computeIfPresent(id, (k, r) -> r.settled(false));
            }
        }

        @Override
        public boolean reachable() {
            return !down;
        }
    }
}
