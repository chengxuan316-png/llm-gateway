import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * 压测工具：固定并发数（闭环模型：每个"用户"发完一个请求再发下一个），持续一段时间，
 * 统计吞吐量、成功率、首 token 延迟（TTFT）和总耗时的分位数。
 *
 * 为什么自己写而不用 JMeter：要解析 SSE 流测 TTFT，还要撑上千个并发长连接。
 * 用虚拟线程写，一个并发就是一个虚拟线程，压测机本身不会先成为瓶颈。
 *
 * 用法：
 *   java -Dkey=sk-gw-xxx -Dconcurrency=400 -Dduration=30 bench/LoadTest.java
 * 参数（-D）：url、key、model（默认 mock-gpt）、concurrency、duration（秒）、warmup（秒，默认 5）、label
 */
public class LoadTest {

    record Result(boolean ok, int status, long startNanos, long ttftMillis, long totalMillis) {
    }

    public static void main(String[] args) throws Exception {
        String url = System.getProperty("url", "http://localhost:8080/v1/chat/completions");
        String key = System.getProperty("key");
        String model = System.getProperty("model", "mock-gpt");
        int concurrency = Integer.getInteger("concurrency", 100);
        int duration = Integer.getInteger("duration", 30);
        int warmup = Integer.getInteger("warmup", 5);
        String label = System.getProperty("label", "");
        if (key == null) {
            System.err.println("missing -Dkey=<gateway api key>");
            System.exit(1);
        }

        String body = "{\"model\":\"" + model + "\",\"stream\":true,\"max_tokens\":200,"
                + "\"messages\":[{\"role\":\"user\",\"content\":\"hello\"}]}";
        HttpRequest request = HttpRequest.newBuilder(URI.create(url))
                .timeout(Duration.ofSeconds(180))
                .header("Content-Type", "application/json")
                .header("Authorization", "Bearer " + key)
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            HttpClient client = HttpClient.newBuilder()
                    .version(HttpClient.Version.HTTP_1_1)
                    .connectTimeout(Duration.ofSeconds(10))
                    .executor(executor)
                    .build();

            if (warmup > 0) {
                run(client, request, concurrency, warmup, executor); // 预热：让 JIT 编译热点代码，结果丢弃
            }
            long start = System.nanoTime();
            List<Result> results = run(client, request, concurrency, duration, executor);
            long end = System.nanoTime();
            report(label, concurrency, results, (end - start) / 1e9);
        }
    }

    private static List<Result> run(HttpClient client, HttpRequest request, int concurrency, int seconds,
                                    ExecutorService executor) throws InterruptedException {
        long deadline = System.nanoTime() + seconds * 1_000_000_000L;
        ConcurrentLinkedQueue<Result> results = new ConcurrentLinkedQueue<>();
        List<Thread> users = new ArrayList<>(concurrency);
        for (int i = 0; i < concurrency; i++) {
            users.add(Thread.ofVirtual().start(() -> {
                while (System.nanoTime() < deadline) {
                    Result result = call(client, request);
                    results.add(result);
                    if (!result.ok()) {
                        // 真实客户端失败后会退避，不会立刻重试；不等的话，快速失败会把失败数刷得很夸张
                        try {
                            Thread.sleep(200);
                        } catch (InterruptedException e) {
                            return;
                        }
                    }
                }
            }));
        }
        for (Thread user : users) {
            user.join(); // 截止时间到了以后，正在进行的请求会跑完再退出
        }
        return new ArrayList<>(results);
    }

    private static Result call(HttpClient client, HttpRequest request) {
        long start = System.nanoTime();
        try {
            HttpResponse<java.io.InputStream> response = client.send(request, HttpResponse.BodyHandlers.ofInputStream());
            if (response.statusCode() != 200) {
                response.body().close();
                return new Result(false, response.statusCode(), start, -1, millisSince(start));
            }
            long ttft = -1;
            boolean done = false;
            try (BufferedReader reader = new BufferedReader(
                    new InputStreamReader(response.body(), StandardCharsets.UTF_8))) {
                String line;
                while ((line = reader.readLine()) != null) {
                    if (ttft < 0 && line.startsWith("data:") && line.contains("\"content\":\"")
                            && !line.contains("\"content\":\"\"")) {
                        ttft = millisSince(start);
                    }
                    if (line.equals("data: [DONE]")) {
                        done = true;
                    }
                }
            }
            return new Result(done, 200, start, ttft, millisSince(start));
        } catch (Exception e) {
            return new Result(false, -1, start, -1, millisSince(start));
        }
    }

    private static long millisSince(long startNanos) {
        return (System.nanoTime() - startNanos) / 1_000_000;
    }

    private static void report(String label, int concurrency, List<Result> results, double seconds) {
        List<Long> total = results.stream().filter(Result::ok).map(Result::totalMillis).sorted().toList();
        List<Long> ttft = results.stream().filter(r -> r.ok() && r.ttftMillis() >= 0)
                .map(Result::ttftMillis).sorted().toList();
        long ok = results.stream().filter(Result::ok).count();
        long failed = results.size() - ok;
        double rps = ok / seconds;

        System.out.printf(Locale.ROOT, "%n== %s concurrency=%d duration=%.1fs%n", label, concurrency, seconds);
        System.out.printf(Locale.ROOT, "requests ok=%d failed=%d  throughput=%.2f req/s%n", ok, failed, rps);
        if (failed > 0) {
            // 失败按状态码分类：-1 是连接层面的错误（超时、被拒绝），其他是 HTTP 状态码
            System.out.println("failures by status: " + results.stream().filter(r -> !r.ok())
                    .collect(java.util.stream.Collectors.groupingBy(Result::status, java.util.TreeMap::new,
                            java.util.stream.Collectors.counting())));
        }
        System.out.printf(Locale.ROOT, "TTFT   p50=%dms p90=%dms p95=%dms p99=%dms%n", p(ttft, 50), p(ttft, 90),
                p(ttft, 95), p(ttft, 99));
        System.out.printf(Locale.ROOT, "total  p50=%dms p90=%dms p95=%dms p99=%dms%n", p(total, 50), p(total, 90),
                p(total, 95), p(total, 99));
        // 失败按状态码：429/503 是网关主动拒绝（快速失败），-1 是连接层面的（超时、被拒绝）
        String byStatus = results.stream().filter(r -> !r.ok())
                .collect(java.util.stream.Collectors.groupingBy(Result::status, java.util.TreeMap::new,
                        java.util.stream.Collectors.counting()))
                .entrySet().stream().map(e -> e.getKey() + ":" + e.getValue())
                .collect(java.util.stream.Collectors.joining(" "));
        // 一行机器可读的结果，方便脚本收集成表格（前 11 列和以前一样，后面是新加的）
        System.out.printf(Locale.ROOT, "RESULT,%s,%d,%d,%d,%.2f,%d,%d,%d,%d,%d,%d,%d,%s%n", label, concurrency, ok,
                failed, rps, p(ttft, 50), p(ttft, 99), p(total, 50), p(total, 99), p(ttft, 90), p(ttft, 95),
                p(total, 95), byStatus.isEmpty() ? "-" : byStatus);
    }

    private static long p(List<Long> sorted, int percentile) {
        if (sorted.isEmpty()) {
            return -1;
        }
        int index = (int) Math.ceil(percentile / 100.0 * sorted.size()) - 1;
        return sorted.get(Math.max(0, Math.min(index, sorted.size() - 1)));
    }
}
