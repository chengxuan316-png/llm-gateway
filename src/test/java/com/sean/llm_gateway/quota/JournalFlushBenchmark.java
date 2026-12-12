package com.sean.llm_gateway.quota;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.LongAdder;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

/**
 * 刷盘策略的对照实验：每条计费记录的追加要多花多少时间，吞吐量是多少。默认不跑：
 *
 *   ./mvnw test -Dtest=JournalFlushBenchmark -Dbench=true [-Dbench.dir=/path/on/the/real/disk]
 *
 * 三种策略：
 *   async        只追加，后台每 10ms fsync 一次（改造前；断电最多丢 10ms，而 Redis 可能已经扣了钱）
 *   group-commit 追加后等 fsync 确认再结算（现在的默认），并发的等待者合并成一次 fsync
 *   per-record   追加后立刻自己 fsync（没有后台线程），对照用
 *
 * 结果取决于磁盘：fsync 在 SSD 上通常零点几毫秒，在云盘上可能几毫秒。默认目录在系统临时目录，
 * 有的系统临时目录在内存里（tmpfs），fsync 几乎不花时间，所以要用 -Dbench.dir 指到真实磁盘上。
 */
@EnabledIfSystemProperty(named = "bench", matches = "true")
class JournalFlushBenchmark {

    private static final byte[] RECORD = ("{\"requestId\":\"0b4f9c1e-0000-0000-0000-000000000000\",\"keyId\":7,"
            + "\"metered\":true,\"model\":\"gpt\",\"provider\":\"openai\",\"stream\":true,\"status\":200,"
            + "\"outcome\":\"OK\",\"promptTokens\":812,\"completionTokens\":356,\"usageEstimated\":false,"
            + "\"costMicros\":4210,\"ttftMs\":640,\"latencyMs\":5100,\"createdAt\":\"2026-12-12T21:00:00\","
            + "\"redisPending\":true,\"attempts\":1,\"client\":\"travel\",\"requestHash\":null,\"awaitSettle\":true}")
            .getBytes();

    @Test
    void compareFlushStrategies() throws Exception {
        Path base = Path.of(System.getProperty("bench.dir", System.getProperty("java.io.tmpdir")));
        int seconds = Integer.getInteger("bench.seconds", 5);
        System.out.printf("journal flush benchmark in %s, %ds per run%n", base, seconds);
        System.out.println("strategy,concurrency,ops_per_s,p50_us,p99_us,p999_us");
        for (int concurrency : new int[] {1, 16, 128, 512}) {
            for (String strategy : List.of("async", "group-commit", "per-record")) {
                run(base, strategy, concurrency, seconds);
            }
        }
    }

    private void run(Path base, String strategy, int concurrency, int seconds) throws Exception {
        Path dir = Files.createTempDirectory(base, "journal-bench-");
        Duration interval = strategy.equals("per-record") ? Duration.ZERO : Duration.ofMillis(10);
        boolean wait = !strategy.equals("async");
        try (UsageJournal journal = new UsageJournal(dir, 64L << 20, interval)) {
            LongAdder ops = new LongAdder();
            List<long[]> samples = new ArrayList<>();
            long end = System.nanoTime() + Duration.ofSeconds(seconds).toNanos();
            List<Thread> threads = new ArrayList<>();
            for (int i = 0; i < concurrency; i++) {
                long[] latencies = new long[Math.max(10_000, 8_000_000 / concurrency)];
                samples.add(latencies);
                threads.add(Thread.ofVirtual().start(() -> {
                    int n = 0;
                    while (System.nanoTime() < end) {
                        long started = System.nanoTime();
                        long position = journal.append(RECORD);
                        if (wait) {
                            journal.awaitDurable(position, Duration.ofSeconds(5));
                        }
                        if (n < latencies.length) {
                            latencies[n++] = System.nanoTime() - started;
                        }
                        ops.increment();
                    }
                    latencies[latencies.length - 1] = n; // 最后一格记条数
                }));
            }
            for (Thread thread : threads) {
                thread.join();
            }
            long[] all = samples.stream()
                    .flatMapToLong(l -> Arrays.stream(l, 0, (int) Math.min(l[l.length - 1], l.length - 1)))
                    .sorted().toArray();
            System.out.printf("%s,%d,%.0f,%d,%d,%d%n", strategy, concurrency, ops.sum() / (double) seconds,
                    percentile(all, 0.50) / 1000, percentile(all, 0.99) / 1000, percentile(all, 0.999) / 1000);
        } finally {
            try (var files = Files.walk(dir)) {
                files.sorted(java.util.Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
            }
        }
    }

    private static long percentile(long[] sorted, double p) {
        return sorted.length == 0 ? 0 : sorted[(int) Math.min(sorted.length - 1, Math.round(p * (sorted.length - 1)))];
    }
}
