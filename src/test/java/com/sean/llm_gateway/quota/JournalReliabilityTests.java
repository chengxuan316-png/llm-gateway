package com.sean.llm_gateway.quota;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.function.BooleanSupplier;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.sean.llm_gateway.config.GatewayProperties;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import tools.jackson.databind.json.JsonMapper;

/**
 * 本地日志的边界情况：静默损坏（翻了一位）、写到一半的尾行、检查点损坏、旧格式，
 * 以及 STRICT / BEST_EFFORT 两种模式下磁盘快满、积压太久时接不接计费请求。
 */
class JournalReliabilityTests {

    @TempDir
    Path dir;

    private final UsageLogWriterTests.FlakyRepository repository = new UsageLogWriterTests.FlakyRepository();
    private final JsonMapper json = JsonMapper.builder().build();
    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    private final List<UsageLogWriter> writers = new ArrayList<>();

    @AfterEach
    void stop() throws Exception {
        for (UsageLogWriter writer : writers) {
            try {
                writer.stop();
            } catch (RuntimeException ignored) {
                // 已经"崩溃"的实例
            }
        }
    }

    @Test
    void afterAFailedFsyncTheJournalRefusesWritesUntilAProbeSucceedsThenStartsANewSegment() throws Exception {
        // fsync 失败之后，不能当作什么都没发生、继续往同一个文件后面追加（那个文件里有多少真的落了盘已经说不清）。
        // 先拒绝写（写库线程改走同步写库），探测成功后换一个新段继续
        Path journalDir = Files.createDirectories(dir.resolve("probe"));
        try (UsageJournal journal = new UsageJournal(journalDir, 1 << 20, Duration.ZERO)) {
            long first = journal.append("{\"n\":1}".getBytes());
            assertThat(journal.awaitDurable(first, Duration.ofSeconds(1))).isTrue();

            journal.failFsyncs = true;
            long second = journal.append("{\"n\":2}".getBytes());
            assertThatThrownBy(() -> journal.awaitDurable(second, Duration.ofSeconds(1)))
                    .isInstanceOf(java.io.UncheckedIOException.class);
            assertThatThrownBy(() -> journal.append("{\"n\":3}".getBytes()))
                    .hasMessageContaining("unusable after a failed fsync");
            assertThat(journal.probe()).as("still failing").isFalse();

            journal.failFsyncs = false;
            assertThat(journal.probe()).isTrue();
            long fourth = journal.append("{\"n\":4}".getBytes());
            assertThat(journal.awaitDurable(fourth, Duration.ofSeconds(1))).isTrue();
            assertThat(UsageJournal.segments(journalDir)).as("recovery opened a fresh segment").hasSize(2);
        }
    }

    @Test
    void aFlippedDigitIsCaughtByTheChecksumInsteadOfBilledWrong() throws Exception {
        repository.down = true;
        UsageLogWriter writer = start(GatewayProperties.Journal.DEFAULT);
        UsageRecord first = record(13);
        UsageRecord damaged = record(13);
        UsageRecord third = record(13);
        List.of(first, damaged, third).forEach(writer::submit);
        writer.crashForTest();

        // 磁盘上第二条的费用 13 被翻成了 93：JSON 照样能解析，没有校验和就会按 93 记账
        Path segment = segments().getLast();
        String content = Files.readString(segment);
        String line = content.lines().filter(l -> l.contains(damaged.requestId())).findFirst().orElseThrow();
        Files.writeString(segment, content.replace(line, line.replace("\"costMicros\":13", "\"costMicros\":93")));

        repository.down = false;
        start(GatewayProperties.Journal.DEFAULT);
        await(() -> repository.saved.size() == 2);
        Thread.sleep(100);
        assertThat(repository.saved).containsOnlyKeys(first.requestId(), third.requestId());
        assertThat(repository.billedMicros.get()).isEqualTo(26);
        assertThat(meters.counter("gateway.usage.journal.corrupt.lines").count()).isEqualTo(1);
        assertThat(Files.readString(dir.resolve("bad-lines.jsonl"))).contains(damaged.requestId());
    }

    @Test
    void aTornFrameAtTheEndOfASegmentIsSkipped() throws Exception {
        repository.down = true;
        UsageLogWriter writer = start(GatewayProperties.Journal.DEFAULT);
        UsageRecord good = record(13);
        writer.submit(good);
        writer.crashForTest();
        // 进程死在写下一行的中间：有校验和前缀，没有换行
        Files.writeString(segments().getLast(), "c:0badc0de {\"requestId\":\"torn\",\"costMi", StandardOpenOption.APPEND);

        repository.down = false;
        UsageLogWriter restarted = start(GatewayProperties.Journal.DEFAULT);
        UsageRecord after = record(13);
        restarted.submit(after);
        await(() -> repository.saved.containsKey(after.requestId()));
        assertThat(repository.saved).containsOnlyKeys(good.requestId(), after.requestId());
    }

    @Test
    void aCorruptCheckpointReplaysFromTheOldestSegmentWithoutBillingTwice() throws Exception {
        UsageLogWriter writer = start(GatewayProperties.Journal.DEFAULT);
        records(40).forEach(writer::submit);
        await(() -> repository.saved.size() == 40);
        writer.stop();
        Files.writeString(dir.resolve("checkpoint"), "\0\0garbage");

        UsageLogWriter restarted = start(GatewayProperties.Journal.DEFAULT);
        UsageRecord after = record(13);
        restarted.submit(after);
        await(() -> repository.saved.containsKey(after.requestId()));
        assertThat(repository.saved).hasSize(41);
        assertThat(repository.billedMicros.get()).isEqualTo(41 * 13);
        assertThat(meters.counter("gateway.usage.journal.corrupt.checkpoints").count()).isEqualTo(1);
    }

    @Test
    void linesWrittenBeforeChecksumsExistedAreStillRead() throws Exception {
        repository.down = true;
        UsageLogWriter writer = start(GatewayProperties.Journal.DEFAULT);
        writer.crashForTest();
        UsageRecord legacy = record(13);
        Files.writeString(segments().getLast(), new String(json.writeValueAsBytes(legacy), StandardCharsets.UTF_8) + "\n",
                StandardOpenOption.APPEND);
        repository.down = false;
        start(GatewayProperties.Journal.DEFAULT);
        await(() -> repository.saved.containsKey(legacy.requestId()));
    }

    @Test
    void strictPausesMeteredRequestsWhenTheDiskIsNearlyFullOrTheBacklogIsTooOld() {
        UsageLogWriter strict = start(GatewayProperties.Journal.DEFAULT);
        assertThat(strict.acceptingMetered()).isTrue();

        strict.simulateForTest(96, null);
        assertThat(strict.acceptingMetered()).as("disk above the critical threshold").isFalse();
        strict.simulateForTest(50, null);
        assertThat(strict.acceptingMetered()).as("recovers on its own").isTrue();

        strict.simulateForTest(50, LocalDateTime.now().minusHours(2));
        assertThat(strict.acceptingMetered()).as("database unreachable for longer than max-backlog-age").isFalse();
        assertThat(strict.blockReason()).contains("waiting for the database");
        strict.simulateForTest(50, LocalDateTime.now().minusMinutes(5));
        assertThat(strict.acceptingMetered()).isTrue();
    }

    @Test
    void bestEffortOnlyWarns() throws Exception {
        Path other = Files.createDirectory(dir.resolve("best-effort"));
        UsageLogWriter bestEffort = start(other, new GatewayProperties.Journal(
                GatewayProperties.Journal.Durability.BEST_EFFORT, Duration.ofSeconds(1), 80, 95, Duration.ofHours(1)));
        bestEffort.simulateForTest(99, LocalDateTime.now().minusDays(1));
        assertThat(bestEffort.acceptingMetered()).isTrue();
    }

    @Test
    void theBacklogAgeFollowsTheOldestRecordNotYetInTheDatabase() throws Exception {
        repository.down = true;
        UsageLogWriter writer = start(GatewayProperties.Journal.DEFAULT);
        writer.submit(record(13));
        Thread.sleep(1_200);
        assertThat(meters.get("gateway.usage.journal.backlog.age.seconds").gauge().value()).isGreaterThanOrEqualTo(1.0);
        repository.down = false;
        await(() -> meters.get("gateway.usage.journal.backlog.age.seconds").gauge().value() == 0);
    }

    // ------------------------------------------------------------ helpers

    private UsageLogWriter start(GatewayProperties.Journal reliability) {
        return start(dir, reliability);
    }

    private UsageLogWriter start(Path journalDir, GatewayProperties.Journal reliability) {
        UsageLogWriter writer = new UsageLogWriter(repository, json, meters, journalDir, 1 << 20, Duration.ofMillis(10),
                100, Duration.ofMillis(20), journalDir.resolve("no-legacy"), Duration.ofMillis(300),
                Duration.ofMillis(200), reliability);
        writers.add(writer);
        writer.start();
        return writer;
    }

    private List<Path> segments() throws Exception {
        try (var files = Files.list(dir)) {
            return files.filter(p -> p.getFileName().toString().startsWith(UsageJournal.PREFIX)).sorted().toList();
        }
    }

    private static List<UsageRecord> records(int n) {
        List<UsageRecord> records = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            records.add(record(13));
        }
        return records;
    }

    private static UsageRecord record(long cost) {
        return new UsageRecord(UUID.randomUUID().toString(), 7, true, "gpt-test", "stub", false, 200, "OK",
                3, 1, false, cost, 120, 450, LocalDateTime.now());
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
}
