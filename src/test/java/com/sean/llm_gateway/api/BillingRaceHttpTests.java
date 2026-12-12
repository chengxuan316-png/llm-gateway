package com.sean.llm_gateway.api;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;

import com.sean.llm_gateway.auth.ApiKeyService;
import com.sean.llm_gateway.quota.BalanceReconciler;
import com.sean.llm_gateway.quota.QuotaService;

import io.micrometer.core.instrument.MeterRegistry;

/**
 * 完整 HTTP 链路上的并发：多个客户端同时发流式、非流式请求（其中一些中途挂断），同时通过管理接口充值，
 * 中途 Redis 丢一次全部数据。结束后两本账必须对得上：
 *
 *   1. 每个客户端收到完整响应的请求，恰好一条账单；
 *   2. MySQL 余额 = 初始 + 充值 − 账单费用；
 *   3. Redis 余额 = MySQL 余额。
 *
 * 和 BillingFaultInjectionTests 的区别：那边直接调用计费组件、精确控制每一步的先后；这里不控制顺序，
 * 走真实的鉴权、准入、转发、记账、写库、对账，靠并发把各种交错跑出来。
 */
class BillingRaceHttpTests extends GatewayTestSupport {

    private static final long START = 10_000_000L;

    @Autowired
    JdbcTemplate jdbc;
    @Autowired
    StringRedisTemplate redis;
    @Autowired
    BalanceReconciler reconciler;
    @Autowired
    QuotaService quota;
    @Autowired
    MeterRegistry meters;

    @Test
    void concurrentRequestsTopUpsAndARedisWipeKeepTheLedgersEqual() throws Exception {
        ApiKeyService.CreatedKey key = apiKeyService.create(new ApiKeyService.KeySpec("race", null, null, null, START));
        upstream.streamEvents = 8;
        upstream.eventIntervalMs = 5;

        AtomicLong toppedUp = new AtomicLong();
        AtomicBoolean running = new AtomicBoolean(true);
        Map<String, Boolean> completed = new ConcurrentHashMap<>();

        Thread admin = Thread.ofVirtual().start(() -> {
            // 充值只在前半段：最后一次充值之后请求还在跑，最后一次重建的余额之后还有在途的账单，
            // 账算错了就会留在结果里，不会被结束时的又一次重建盖掉
            int round = 0;
            while (running.get() && round < 20) {
                try {
                    Thread.sleep(25);
                    if (++round == 10) {
                        redis.getConnectionFactory().getConnection().serverCommands().flushAll(); // Redis 重启，没持久化
                        continue;
                    }
                    HttpResponse<String> topUp = client.send(HttpRequest.newBuilder(
                                    URI.create("http://localhost:" + port + "/admin/keys/" + key.id() + "/topup"))
                            .header("X-Admin-Token", ADMIN_TOKEN).header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofString("{\"amountUsd\":0.0001}")).build(),
                            HttpResponse.BodyHandlers.ofString());
                    if (topUp.statusCode() == 200) {
                        toppedUp.addAndGet(100);
                    }
                } catch (Exception e) {
                    return;
                }
            }
        });

        List<Thread> clients = new ArrayList<>();
        for (int c = 0; c < 8; c++) {
            int seed = c;
            clients.add(Thread.ofVirtual().start(() -> {
                Random random = new Random(seed);
                for (int i = 0; i < 20; i++) {
                    boolean stream = random.nextBoolean();
                    boolean hangUp = stream && random.nextInt(5) == 0;
                    try {
                        HttpResponse<InputStream> response = client.send(HttpRequest.newBuilder(
                                        URI.create("http://localhost:" + port + "/v1/chat/completions"))
                                .header("Authorization", "Bearer " + key.key())
                                .POST(HttpRequest.BodyPublishers.ofString("{\"model\":\"gpt-test\",\"max_tokens\":50,"
                                        + "\"stream\":" + stream + ",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}"))
                                .build(), HttpResponse.BodyHandlers.ofInputStream());
                        String requestId = response.headers().firstValue("X-Request-Id").orElseThrow();
                        try (InputStream body = response.body()) {
                            if (hangUp) {
                                body.readNBytes(60); // 收到一点就挂断
                                continue;
                            }
                            String text = new String(body.readAllBytes());
                            if (response.statusCode() == 200 && (!stream || text.contains("[DONE]"))) {
                                completed.put(requestId, true);
                            }
                        }
                    } catch (Exception e) {
                        // 统计里只看收到完整响应的请求
                    }
                }
            }));
        }
        for (Thread client : clients) {
            client.join();
        }
        running.set(false);
        admin.join();

        settle(key.id());

        List<Map<String, Object>> rows = jdbc.queryForList(
                "SELECT request_id, COUNT(*) AS n FROM usage_logs WHERE key_id = ? GROUP BY request_id", key.id());
        Map<String, Long> billsPerRequest = new java.util.HashMap<>();
        rows.forEach(r -> billsPerRequest.put((String) r.get("request_id"), ((Number) r.get("n")).longValue()));
        assertThat(completed).as("enough requests went through").hasSizeGreaterThan(100);
        assertThat(completed.keySet()).allSatisfy(id -> assertThat(billsPerRequest.get(id)).as(id).isEqualTo(1L));

        long billed = jdbc.queryForObject("SELECT COALESCE(SUM(cost_micros), 0) FROM usage_logs WHERE key_id = ?",
                Long.class, key.id());
        long database = jdbc.queryForObject("SELECT balance_micros FROM api_keys WHERE id = ?", Long.class, key.id());
        assertThat(toppedUp.get()).isPositive();
        assertThat(database).as("MySQL = start + top-ups - bills").isEqualTo(START + toppedUp.get() - billed);
        assertThat(Long.parseLong(redis.opsForValue().get("gw:{k" + key.id() + "}:bal")))
                .as("Redis = MySQL").isEqualTo(database);
    }

    /** 等所有账单入库、待对账的补完、在途预扣退回，再重建一次余额（如果刚被删掉），直到稳定 */
    private void settle(long keyId) throws Exception {
        long deadline = System.currentTimeMillis() + 30_000;
        while (System.currentTimeMillis() < deadline) {
            double lag = meters.get("gateway.usage.journal.lag.bytes").gauge().value();
            quota.releaseExpired(System.currentTimeMillis() + Duration.ofMinutes(16).toMillis());
            reconciler.retryBalanceResets();
            reconciler.reconcileOnce();
            Integer pending = jdbc.queryForObject(
                    "SELECT COUNT(*) FROM usage_logs WHERE key_id = ? AND redis_pending", Integer.class, keyId);
            if (lag == 0 && pending == 0 && redis.hasKey("gw:{k" + keyId + "}:bal")) {
                Thread.sleep(500); // 写库线程每 100ms 一轮：确认没有新东西
                if (meters.get("gateway.usage.journal.lag.bytes").gauge().value() == 0) {
                    return;
                }
            }
            if (!redis.hasKey("gw:{k" + keyId + "}:bal")) {
                // 余额刚被删：发一个请求让它重建（这个请求自己也会记账，一起核对）
                client.send(HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/v1/models")).GET().build(),
                        HttpResponse.BodyHandlers.discarding());
                quota.admit(new com.sean.llm_gateway.auth.ApiKeyInfo(keyId, "race", "ACTIVE", null, null, null, true),
                        new com.sean.llm_gateway.provider.ResolvedRoute("m", "m", "p", null, null,
                                java.math.BigDecimal.ZERO, java.math.BigDecimal.ZERO), 0, 0);
            }
            Thread.sleep(200);
        }
        throw new AssertionError("did not settle within 30s");
    }
}
