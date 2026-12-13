package com.sean.llm_gateway.api;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.InputStream;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.function.BooleanSupplier;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import com.sean.llm_gateway.resilience.Bulkhead;

/**
 * 完整链路上的并发隔离。上游被"按住"（收到请求不回），模拟一个上游突然不响应：
 *   - 它的在途请求堆到上限后，同一个模型的请求切到备用上游，只能打它的模型快速失败，不排队；
 *   - 一个 key 占满自己的并发额度，别的 key 不受影响；整个实例的上限兜底；
 *   - 客户端中途断开，名额照样释放。
 */
class BulkheadHttpTests extends GatewayTestSupport {

    @DynamicPropertySource
    static void bulkheadProperties(DynamicPropertyRegistry registry) {
        registry.add("gateway.bulkhead.global", () -> "8");
        registry.add("gateway.bulkhead.per-key", () -> "5");
        registry.add("gateway.bulkhead.providers.stub-openai", () -> "3");
        registry.add("gateway.bulkhead.max-wait", () -> "50ms");
        registry.add("gateway.bulkhead.max-queue", () -> "2");
    }

    @Autowired
    Bulkhead bulkhead;

    private final List<CompletableFuture<HttpResponse<String>>> inFlight = new ArrayList<>();

    @AfterEach
    void releaseEverything() {
        upstream.reset();
        backup.reset();
        inFlight.forEach(f -> f.join());
        await(() -> bulkhead.inFlightGlobal() == 0);
    }

    @Test
    void aHungUpstreamOnlyFillsItsOwnCompartment() throws Exception {
        upstream.hold = new CountDownLatch(1);
        for (int i = 0; i < 3; i++) {
            inFlight.add(sendAsync(apiKey, "ha-test", false));
        }
        await(() -> bulkhead.inFlight("stub-openai") == 3);

        // 同一个模型还有备用上游：主上游满了就切过去，马上返回
        long started = System.currentTimeMillis();
        HttpResponse<String> failover = post(body("ha-test", false));
        assertThat(failover.statusCode()).isEqualTo(200);
        assertThat(backup.requestCount.get()).isEqualTo(1);

        // 只能打这个上游的模型：快速失败，不排队等
        HttpResponse<String> onlyThatUpstream = post(body("gpt-test", false));
        assertThat(onlyThatUpstream.statusCode()).isEqualTo(503);
        assertThat(onlyThatUpstream.body()).contains("upstream_overloaded");
        assertThat(onlyThatUpstream.headers().firstValue("Retry-After")).hasValue("1");
        assertThat(System.currentTimeMillis() - started).as("no waiting on the hung upstream").isLessThan(2_000);
        assertThat(upstream.held.get()).as("the hung upstream got no extra requests").isEqualTo(3);

        upstream.hold.countDown();
        for (var f : inFlight) {
            assertThat(f.join().statusCode()).isEqualTo(200);
        }
        await(() -> bulkhead.inFlight("stub-openai") == 0);
    }

    @Test
    void oneKeyCannotTakeEveryoneElsesCapacity() throws Exception {
        String hog = apiKeyService.create("hog", null).key();
        String other = apiKeyService.create("other", null).key();
        String third = apiKeyService.create("third", null).key();
        upstream.hold = new CountDownLatch(1);
        for (int i = 0; i < 5; i++) {
            inFlight.add(sendAsync(hog, "claude-test", false));
        }
        await(() -> upstream.held.get() == 5);

        HttpResponse<String> sixth = send(hog, "claude-test");
        assertThat(sixth.statusCode()).isEqualTo(429);
        assertThat(sixth.body()).contains("concurrency_limit_exceeded");
        assertThat(sixth.headers().firstValue("Retry-After")).hasValue("1");

        // 别的 key 照常进得来
        for (int i = 0; i < 3; i++) {
            inFlight.add(sendAsync(other, "claude-test", false));
        }
        await(() -> upstream.held.get() == 8);

        // 整个实例 8 个满了：谁都进不来
        HttpResponse<String> full = send(third, "claude-test");
        assertThat(full.statusCode()).isEqualTo(503);
        assertThat(full.body()).contains("gateway_overloaded");

        upstream.hold.countDown();
        for (var f : inFlight) {
            assertThat(f.join().statusCode()).isEqualTo(200);
        }
    }

    @Test
    void aClientThatDisconnectsGivesItsPermitsBack() throws Exception {
        upstream.streamEvents = 2_000;
        upstream.eventIntervalMs = 5; // 一个要 10 秒的流
        HttpResponse<InputStream> response = client.send(request(body("gpt-test", true)),
                HttpResponse.BodyHandlers.ofInputStream());
        InputStream stream = response.body();
        stream.readNBytes(200); // 开始收字了
        assertThat(bulkhead.inFlight("stub-openai")).isEqualTo(1);
        assertThat(bulkhead.inFlightGlobal()).isEqualTo(1);
        stream.close(); // 客户端断开
        await(() -> bulkhead.inFlightGlobal() == 0 && bulkhead.inFlight("stub-openai") == 0);
    }

    private CompletableFuture<HttpResponse<String>> sendAsync(String key, String model, boolean stream) {
        return client.sendAsync(request(key, body(model, stream)), HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> send(String key, String model) throws Exception {
        return client.send(request(key, body(model, false)), HttpResponse.BodyHandlers.ofString());
    }

    private HttpRequest request(String key, String body) {
        return HttpRequest.newBuilder(request(body).uri())
                .header("Content-Type", "application/json")
                .header("Authorization", "Bearer " + key)
                .POST(HttpRequest.BodyPublishers.ofString(body)).build();
    }

    private static String body(String model, boolean stream) {
        return "{\"model\":\"" + model + "\",\"stream\":" + stream
                + ",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}";
    }

    private static void await(BooleanSupplier condition) {
        long deadline = System.currentTimeMillis() + 10_000;
        while (!condition.getAsBoolean()) {
            assertThat(System.currentTimeMillis()).as("condition not met in time").isLessThan(deadline);
            try {
                Thread.sleep(20);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }
}
