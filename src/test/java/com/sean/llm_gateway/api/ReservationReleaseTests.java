package com.sean.llm_gateway.api;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;

import com.sean.llm_gateway.auth.ApiKeyInfo;
import com.sean.llm_gateway.auth.ApiKeyService;
import com.sean.llm_gateway.provider.ModelRouter;
import com.sean.llm_gateway.quota.QuotaService;

/**
 * 进程被强杀时，在途请求的预扣永远不会结算。后台按截止时间把它们退回去，
 * 而且截止时间判断错了（请求只是慢）也不会把账算错。
 */
class ReservationReleaseTests extends GatewayTestSupport {

    private static final long START = 1_000_000L;
    private static final long LATER = Duration.ofMinutes(16).toMillis(); // 超过默认 15 分钟的截止时间

    @Autowired
    QuotaService quota;

    @Autowired
    ModelRouter router;

    @Autowired
    StringRedisTemplate redis;

    @Autowired
    JdbcTemplate jdbc;

    // The shared Testcontainers Redis can still hold reservations from other
    // test classes. Advance their clock before testing the global release count.
    @BeforeEach
    void releasePriorTestReservations() {
        quota.releaseExpired(System.currentTimeMillis() + LATER);
    }

    @Test
    void aReservationThatNeverSettlesIsRefunded() {
        ApiKeyService.CreatedKey key = apiKeyService.create(
                new ApiKeyService.KeySpec("orphan", null, null, null, START));
        ApiKeyInfo info = new ApiKeyInfo(key.id(), "orphan", "active", null, null, null, true);
        var route = router.resolve("gpt-test").orElseThrow().targets().get(0).route();

        // 准入、预扣，然后"进程死了"：永远不结算
        assertThat(quota.admit(info, route, 100, 1000, "dead-request")).isInstanceOf(QuotaService.Allowed.class);
        long reserved = START - redisBalance(key.id());
        assertThat(reserved).isPositive();

        assertThat(quota.releaseExpired(System.currentTimeMillis()).reservations())
                .as("not expired yet").isZero();
        QuotaService.Released released = quota.releaseExpired(System.currentTimeMillis() + LATER);
        assertThat(released.reservations()).isEqualTo(1);
        assertThat(released.micros()).isEqualTo(reserved);
        assertThat(redisBalance(key.id())).isEqualTo(START);

        // 再清理一次什么都不变
        assertThat(quota.releaseExpired(System.currentTimeMillis() + LATER).reservations()).isZero();
        assertThat(redisBalance(key.id())).isEqualTo(START);
    }

    @Test
    void aSlowRequestReleasedEarlyStillPaysExactlyItsCost() throws Exception {
        ApiKeyService.CreatedKey key = apiKeyService.create(
                new ApiKeyService.KeySpec("slow", null, null, null, START));
        upstream.streamEvents = 5;
        upstream.eventIntervalMs = 250;
        CompletableFuture<HttpResponse<String>> slow = CompletableFuture.supplyAsync(() -> send(key.key()));
        awaitReservation(key.id());

        // 截止时间判断错了：请求还活着，预扣就被退了
        assertThat(quota.releaseExpired(System.currentTimeMillis() + LATER).reservations()).isEqualTo(1);
        assertThat(redisBalance(key.id())).isEqualTo(START);

        assertThat(slow.get().statusCode()).isEqualTo(200);
        long deadline = System.currentTimeMillis() + 5_000;
        Long spent;
        while ((spent = jdbc.queryForObject("SELECT SUM(cost_micros) FROM usage_logs WHERE key_id = ?",
                Long.class, key.id())) == null) {
            assertThat(System.currentTimeMillis()).isLessThan(deadline);
            Thread.sleep(50);
        }
        // 结算时没有预扣可退补，直接扣实际费用：和数据库一致
        assertThat(redisBalance(key.id())).isEqualTo(START - spent);
        assertThat(jdbc.queryForObject("SELECT balance_micros FROM api_keys WHERE id = ?", Long.class, key.id()))
                .isEqualTo(START - spent);
    }

    private HttpResponse<String> send(String key) {
        try {
            return client.send(HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/v1/chat/completions"))
                    .header("Content-Type", "application/json")
                    .header("Authorization", "Bearer " + key)
                    .POST(HttpRequest.BodyPublishers.ofString(
                            "{\"model\":\"gpt-test\",\"stream\":true,\"max_tokens\":200,\"messages\":[]}"))
                    .build(), HttpResponse.BodyHandlers.ofString());
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private void awaitReservation(long keyId) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 5_000;
        while (redis.opsForZSet().size("gw:{k" + keyId + "}:resv") == 0) {
            assertThat(System.currentTimeMillis()).isLessThan(deadline);
            Thread.sleep(20);
        }
    }

    private long redisBalance(long keyId) {
        return com.sean.llm_gateway.quota.QuotaService.redisBalance(redis, keyId);
    }
}
