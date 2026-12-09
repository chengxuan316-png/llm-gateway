package com.sean.llm_gateway.api;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;

import com.sean.llm_gateway.auth.ApiKeyService;

import tools.jackson.databind.JsonNode;

/**
 * 限流和计费的端到端测试：真实的 HTTP 请求、Redis 里的 Lua 脚本、MySQL 里的用量日志和余额。
 * gpt-test 的单价是输入 1 微美元/token、输出 2 微美元/token；假上游每次返回 3 个输入 + 1 个输出 token。
 */
class QuotaIntegrationTests extends GatewayTestSupport {

    private static final String CHAT = "{\"model\":\"gpt-test\",\"messages\":[]}";

    @Autowired
    JdbcTemplate jdbc;

    @Test
    void rpmLimitReturns429WithOpenAiStyleHeaders() throws Exception {
        String key = createKey(2, null, null);
        assertThat(send(key, CHAT).statusCode()).isEqualTo(200);
        assertThat(send(key, CHAT).statusCode()).isEqualTo(200);
        upstream.reset();

        HttpResponse<String> limited = send(key, CHAT);

        assertThat(limited.statusCode()).isEqualTo(429);
        assertThat(limited.headers().firstValue("Retry-After")).isPresent();
        assertThat(limited.headers().firstValue("x-ratelimit-limit-requests")).contains("2");
        assertThat(json.readTree(limited.body()).get("error").get("code").asString()).isEqualTo("rate_limit_exceeded");
        assertThat(upstream.lastRequestBody).isNull(); // 被限流的请求不会打到上游
    }

    @Test
    void tpmLimitCountsMaxTokensUpFrontAndRefundsAfterwards() throws Exception {
        String key = createKey(null, 1500, null);

        // 单个请求预估就超过 1500，直接拒绝
        HttpResponse<String> tooBig = send(key, "{\"model\":\"gpt-test\",\"max_tokens\":2000,\"messages\":[]}");
        assertThat(tooBig.statusCode()).isEqualTo(429);
        assertThat(tooBig.headers().firstValue("x-ratelimit-limit-tokens")).contains("1500");

        // 每个请求预占约 1000，但实际只用了 4 个，结算后退回，所以接连两个都能通过
        String chat = "{\"model\":\"gpt-test\",\"max_tokens\":1000,\"messages\":[]}";
        assertThat(send(key, chat).statusCode()).isEqualTo(200);
        assertThat(send(key, chat).statusCode()).isEqualTo(200);
    }

    @Test
    void insufficientBalanceIsRejected() throws Exception {
        String key = createKey(null, null, 300L);

        // max_tokens 1000 → 预估费用至少 2000 微美元，余额只有 300
        HttpResponse<String> response = send(key, "{\"model\":\"gpt-test\",\"max_tokens\":1000,\"messages\":[]}");

        assertThat(response.statusCode()).isEqualTo(429);
        assertThat(response.body()).contains("insufficient_quota");
    }

    @Test
    void usageIsLoggedAndDatabaseBalanceIsDeducted() throws Exception {
        ApiKeyService.CreatedKey created = apiKeyService.create(
                new ApiKeyService.KeySpec("billing", null, null, null, 1_000_000L));

        HttpResponse<String> response = send(created.key(), CHAT);
        assertThat(response.statusCode()).isEqualTo(200);
        String requestId = response.headers().firstValue("X-Request-Id").orElseThrow();

        Map<String, Object> row = awaitUsageRow(requestId);
        assertThat(row.get("outcome")).isEqualTo("OK");
        assertThat(((Number) row.get("prompt_tokens")).intValue()).isEqualTo(3);
        assertThat(((Number) row.get("completion_tokens")).intValue()).isEqualTo(1);
        assertThat(((Number) row.get("cost_micros")).longValue()).isEqualTo(5); // 3×1 + 1×2
        assertThat(row.get("usage_estimated")).isEqualTo(false);
        // 日志和扣款在同一个事务里，日志出现时余额一定已经扣了
        assertThat(jdbc.queryForObject("SELECT balance_micros FROM api_keys WHERE id = ?", Long.class, created.id()))
                .isEqualTo(999_995L);
    }

    @Test
    void clientAbortIsBilledByEstimatedOutput() throws Exception {
        String key = createKey(null, null, 1_000_000L);
        upstream.streamEvents = 500;
        upstream.eventIntervalMs = 20;

        HttpResponse<InputStream> response = client.send(HttpRequest.newBuilder(chatUri())
                        .header("Authorization", "Bearer " + key)
                        .POST(HttpRequest.BodyPublishers.ofString("{\"model\":\"gpt-test\",\"stream\":true}")).build(),
                HttpResponse.BodyHandlers.ofInputStream());
        String requestId = response.headers().firstValue("X-Request-Id").orElseThrow();
        try (InputStream in = response.body()) {
            BufferedReader reader = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8));
            for (int i = 0; i < 10; i++) {
                reader.readLine(); // 收到几个 token 就挂断
            }
        }

        Map<String, Object> row = awaitUsageRow(requestId);
        assertThat(row.get("outcome")).isEqualTo("CLIENT_ABORT");
        assertThat(row.get("usage_estimated")).isEqualTo(true);       // 上游没来得及发 usage，用估算
        assertThat(((Number) row.get("completion_tokens")).intValue()).isBetween(1, 499);
        assertThat(((Number) row.get("cost_micros")).longValue()).isPositive(); // 已经输出的部分照样收费
    }

    @Test
    void topUpRestoresAccess() throws Exception {
        ApiKeyService.CreatedKey created = apiKeyService.create(
                new ApiKeyService.KeySpec("topup", null, null, null, 0L));
        assertThat(send(created.key(), CHAT).statusCode()).isEqualTo(429);

        HttpResponse<String> topUp = admin("/admin/keys/" + created.id() + "/topup", "{\"amountUsd\":1}");
        assertThat(topUp.statusCode()).isEqualTo(200);
        assertThat(json.readTree(topUp.body()).get("balanceUsd").decimalValue()).isEqualByComparingTo("1");

        assertThat(send(created.key(), CHAT).statusCode()).isEqualTo(200);
    }

    @Test
    void adminUsageEndpointSummarisesRequests() throws Exception {
        ApiKeyService.CreatedKey created = apiKeyService.create(
                new ApiKeyService.KeySpec("usage-view", null, null, null, null));
        String lastId = null;
        for (int i = 0; i < 3; i++) {
            lastId = send(created.key(), CHAT).headers().firstValue("X-Request-Id").orElseThrow();
        }
        awaitUsageRow(lastId);

        HttpResponse<String> usage = client.send(HttpRequest.newBuilder(
                        URI.create("http://localhost:" + port + "/admin/keys/" + created.id() + "/usage"))
                .header("X-Admin-Token", ADMIN_TOKEN).GET().build(), HttpResponse.BodyHandlers.ofString());

        JsonNode body = json.readTree(usage.body());
        assertThat(body.get("requests").asInt()).isEqualTo(3);
        assertThat(body.get("completionTokens").asInt()).isEqualTo(3);
        assertThat(body.get("recent")).hasSize(3);
    }

    // ---------------------------------------------------------------- helpers

    private String createKey(Integer rpm, Integer tpm, Long balanceMicros) {
        return apiKeyService.create(new ApiKeyService.KeySpec("quota-test", null, rpm, tpm, balanceMicros)).key();
    }

    private URI chatUri() {
        return URI.create("http://localhost:" + port + "/v1/chat/completions");
    }

    private HttpResponse<String> send(String key, String body) throws Exception {
        return client.send(HttpRequest.newBuilder(chatUri())
                        .header("Content-Type", "application/json")
                        .header("Authorization", "Bearer " + key)
                        .POST(HttpRequest.BodyPublishers.ofString(body)).build(),
                HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> admin(String path, String body) throws Exception {
        return client.send(HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
                        .header("X-Admin-Token", ADMIN_TOKEN)
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString(body)).build(),
                HttpResponse.BodyHandlers.ofString());
    }

    /** 用量日志是异步批量写的，轮询等它出现。 */
    private Map<String, Object> awaitUsageRow(String requestId) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 5_000;
        while (System.currentTimeMillis() < deadline) {
            List<Map<String, Object>> rows =
                    jdbc.queryForList("SELECT * FROM usage_logs WHERE request_id = ?", requestId);
            if (!rows.isEmpty()) {
                return rows.get(0);
            }
            Thread.sleep(50);
        }
        throw new AssertionError("usage log for " + requestId + " was not written within 5s");
    }
}
