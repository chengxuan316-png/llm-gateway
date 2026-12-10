package com.sean.llm_gateway.quota;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.dao.DataAccessResourceFailureException;

import com.sean.llm_gateway.config.GatewayProperties;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import tools.jackson.databind.json.JsonMapper;

/**
 * 用量日志写库失败时的重试、落盘、补写。不需要真数据库：用一个可以随时"挂掉"的假仓库。
 */
class UsageLogWriterTests {

    @TempDir
    Path spillDir;

    private final FlakyRepository repository = new FlakyRepository();

    @Test
    void briefOutageIsAbsorbedByRetries() throws Exception {
        repository.failNext.set(2); // 前两次失败，第三次成功（最多重试 3 次）
        UsageLogWriter writer = newWriter();
        writer.start();

        UsageRecord record = record(100);
        writer.submit(record);

        await(() -> repository.saved.containsKey(record.requestId()));
        assertThat(repository.calls.get()).isEqualTo(3);
        assertThat(spillFiles()).isEmpty(); // 重试就扛住了，不需要落盘
        writer.stop();
    }

    @Test
    void longOutageSpillsToDiskAndReplaysAfterRecovery() throws Exception {
        repository.down = true;
        UsageLogWriter writer = newWriter();
        writer.start();

        UsageRecord record = record(100);
        writer.submit(record);

        await(() -> spillFiles().size() == 1);
        assertThat(repository.saved).isEmpty();
        assertThat(writer.pendingSpillFiles()).isEqualTo(1);

        // 数据库恢复：下一轮补写把文件写进去，然后删掉文件
        repository.down = false;
        writer.replaySpilled();

        assertThat(repository.saved).containsOnlyKeys(record.requestId());
        assertThat(repository.saved.get(record.requestId())).isEqualTo(record); // 落盘再读回来，内容一字不差
        assertThat(spillFiles()).isEmpty();
        assertThat(writer.pendingSpillFiles()).isZero();
        writer.stop();
    }

    @Test
    void shutdownDuringOutageSpillsQueueAndNextStartReplaysIt() throws Exception {
        repository.down = true;
        UsageLogWriter first = newWriter(); // 不启动后台线程：模拟记录还在队列里就开始停机
        List<UsageRecord> records = List.of(record(1), record(2), record(3));
        records.forEach(first::submit);

        first.stop();
        assertThat(spillFiles()).hasSize(1);

        // 重启后数据库已经恢复：启动时自动补写，不需要人工介入
        repository.down = false;
        UsageLogWriter second = newWriter();
        second.start();

        await(() -> repository.saved.size() == 3);
        await(() -> spillFiles().isEmpty());
        second.stop();
    }

    @Test
    void replayingTheSameFileTwiceDoesNotDoubleBill() throws Exception {
        UsageSpillStore store = new UsageSpillStore(spillDir, JsonMapper.builder().build());
        UsageRecord record = record(100);
        repository.saveBatch(List.of(record)); // 已经写进去了，但文件也还在（比如删文件前进程崩了）
        store.spill(List.of(record));

        UsageLogWriter writer = newWriter();
        writer.replaySpilled();

        assertThat(repository.saved).hasSize(1);
        assertThat(repository.billedMicros).hasValue(100); // 只扣了一次钱
        assertThat(spillFiles()).isEmpty();
    }

    @Test
    void unreadableSpillFileIsSetAsideInsteadOfBlockingReplay() throws Exception {
        UsageSpillStore store = new UsageSpillStore(spillDir, JsonMapper.builder().build());
        Files.createDirectories(spillDir);
        Files.writeString(spillDir.resolve("usage-0000000000001-broken.jsonl"), "{not json\n");
        UsageRecord good = record(5);
        store.spill(List.of(good));

        newWriter().replaySpilled();

        assertThat(repository.saved).containsOnlyKeys(good.requestId()); // 坏文件不影响后面的文件
        try (var files = Files.list(spillDir)) {
            assertThat(files.map(p -> p.getFileName().toString()).toList())
                    .containsExactly("usage-0000000000001-broken.jsonl.bad");
        }
    }

    // ---------------------------------------------------------------- helpers

    private UsageLogWriter newWriter() {
        GatewayProperties properties = new GatewayProperties(null, null, Map.of(), Map.of(), null,
                new GatewayProperties.Quota(Duration.ofSeconds(60), 1024, 100, 10, Duration.ofMillis(10),
                        3, Duration.ofMillis(1), spillDir.toString(), Duration.ofHours(1), Duration.ofSeconds(5)),
                null, 3, null);
        return new UsageLogWriter(repository, properties, new SimpleMeterRegistry(), JsonMapper.builder().build());
    }

    private List<Path> spillFiles() {
        return new UsageSpillStore(spillDir, JsonMapper.builder().build()).pending();
    }

    private static UsageRecord record(long costMicros) {
        return new UsageRecord(UUID.randomUUID().toString(), 7, true, "gpt-test", "stub", false, 200, "OK",
                3, 1, false, costMicros, 120, 450, LocalDateTime.of(2026, 12, 10, 20, 0, 0, 123_000_000));
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 5_000;
        while (!condition.getAsBoolean()) {
            if (System.currentTimeMillis() > deadline) {
                throw new AssertionError("condition not met within 5s");
            }
            Thread.sleep(10);
        }
    }

    /** 假仓库：可以让它挂掉，或者让接下来几次调用失败；和真仓库一样按 request_id 去重。 */
    static final class FlakyRepository extends UsageLogRepository {
        volatile boolean down;
        final AtomicInteger failNext = new AtomicInteger();
        final AtomicInteger calls = new AtomicInteger();
        final AtomicInteger billedMicros = new AtomicInteger();
        final Map<String, UsageRecord> saved = java.util.Collections.synchronizedMap(new LinkedHashMap<>());

        FlakyRepository() {
            super(null, null);
        }

        @Override
        public int saveBatch(List<UsageRecord> batch) {
            calls.incrementAndGet();
            if (down || failNext.getAndUpdate(n -> Math.max(0, n - 1)) > 0) {
                throw new DataAccessResourceFailureException("database is down");
            }
            List<UsageRecord> fresh = new ArrayList<>();
            for (UsageRecord r : batch) {
                if (saved.putIfAbsent(r.requestId(), r) == null) {
                    fresh.add(r);
                    billedMicros.addAndGet((int) r.costMicros());
                }
            }
            return fresh.size();
        }
    }
}
