package com.sean.llm_gateway.api;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.TestPropertySource;

import com.sean.llm_gateway.auth.ApiKeyService;
import com.sean.llm_gateway.provider.TokenCalibration;
import com.sean.llm_gateway.quota.TokenEstimates;

import tools.jackson.databind.JsonNode;

/**
 * 影子估算：上游返回了真实 usage，网关也按没有 usage 时的方法估一遍，记下来，管理接口按模型和来源汇总误差。
 * 评测脚本（eval/token-estimate）就是靠它量各家模型、各类内容的估算误差的。
 */
@TestPropertySource(properties = "gateway.quota.estimate-shadow-rate=1")
class TokenEstimateShadowTests extends GatewayTestSupport {

    @Autowired
    JdbcTemplate jdbc;

    @Test
    void realUsageIsComparedWithTheEstimate() throws Exception {
        ApiKeyService.CreatedKey key = apiKeyService.create(new ApiKeyService.KeySpec("shadow", null, null, null, null));
        upstream.streamEvents = 30; // 每个 chunk 是 "tok0"、"tok1"…，上游报告 completion_tokens = 30
        HttpResponse<String> response = client.send(HttpRequest.newBuilder(
                        URI.create("http://localhost:" + port + "/v1/chat/completions"))
                .header("Authorization", "Bearer " + key.key())
                .header("X-Gateway-Client", "token-eval-en")
                .POST(HttpRequest.BodyPublishers.ofString("{\"model\":\"gpt-test\",\"stream\":true,"
                        + "\"messages\":[{\"role\":\"user\",\"content\":\"count to thirty\"}]}"))
                .build(), HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(200);
        String requestId = response.headers().firstValue("X-Request-Id").orElseThrow();

        Map<String, Object> row = awaitRow(requestId);
        StringBuilder streamed = new StringBuilder();
        for (int i = 0; i < 30; i++) {
            streamed.append("tok").append(i);
        }
        assertThat(row.get("usage_estimated")).isEqualTo(false); // 账单用的是真实 usage
        assertThat(((Number) row.get("completion_tokens")).intValue()).isEqualTo(30);
        assertThat(((Number) row.get("est_completion_tokens")).intValue())
                .isEqualTo(TokenEstimates.text(streamed, TokenCalibration.DEFAULT));
        assertThat(((Number) row.get("output_chunks")).intValue()).isEqualTo(30);
        assertThat(row.get("est_prompt_tokens")).isNotNull();

        HttpResponse<String> report = client.send(HttpRequest.newBuilder(URI.create(
                        "http://localhost:" + port + "/admin/keys/" + key.id() + "/estimate-accuracy"))
                .header("X-Admin-Token", ADMIN_TOKEN).GET().build(), HttpResponse.BodyHandlers.ofString());
        JsonNode rows = json.readTree(report.body()).get("rows");
        assertThat(rows).hasSize(1);
        JsonNode accuracy = rows.get(0);
        assertThat(accuracy.get("client").asString()).isEqualTo("token-eval-en");
        assertThat(accuracy.get("requests").asInt()).isEqualTo(1);
        assertThat(accuracy.get("chunk_mape").asDouble()).isZero(); // 假上游正好一个 chunk 报一个 token
        assertThat(accuracy.get("completionRatio").asDouble())
                .isEqualTo(Math.round(30_000.0 / TokenEstimates.text(streamed, TokenCalibration.DEFAULT)) / 1000.0);
    }

    private Map<String, Object> awaitRow(String requestId) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 5_000;
        while (System.currentTimeMillis() < deadline) {
            List<Map<String, Object>> rows = jdbc.queryForList("SELECT * FROM usage_logs WHERE request_id = ?",
                    requestId);
            if (!rows.isEmpty()) {
                return rows.get(0);
            }
            Thread.sleep(50);
        }
        throw new AssertionError("no usage row for " + requestId);
    }
}
