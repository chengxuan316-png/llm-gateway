package com.sean.llm_gateway.api;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.http.HttpResponse;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * 流式请求的切换边界：在给客户端写出第一个有效事件（文字或工具调用）之前，上游断了都可以换；
 * 写出之后就不能换了，否则客户端会收到两份拼在一起的回答。无论哪种情况，一个请求只结算一次。
 */
class StreamFailoverTests extends GatewayTestSupport {

    private static final String HA_STREAM = "{\"model\":\"ha-test\",\"stream\":true,\"messages\":[]}";

    @Autowired
    JdbcTemplate jdbc;

    @Test
    void upstreamThatDiesAfterItsHeadersIsReplacedByTheBackup() throws Exception {
        upstream.breakBeforeFirstEvent = true; // 先回 200，然后一个事件都没发就断开

        HttpResponse<String> response = post(HA_STREAM);

        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.body()).contains("tok0", "tok2").endsWith("data: [DONE]\n\n");
        assertThat(upstream.requestCount).hasValue(1);
        assertThat(backup.requestCount).hasValue(1);
        Map<String, Object> usage = onlyUsageRow(response);
        assertThat(usage.get("provider")).isEqualTo("stub-backup");
        assertThat(usage.get("outcome")).isEqualTo("OK");
    }

    @Test
    void anOpeningRoleChunkIsNotYetOutput() throws Exception {
        // 只有 role、没有内容的开场 chunk 不算有效事件：断在它之后，客户端仍然什么都没看到
        upstream.breakAfterRoleChunk = true;

        HttpResponse<String> response = post(HA_STREAM);

        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.body()).contains("tok0").endsWith("data: [DONE]\n\n");
        assertThat(response.body()).doesNotContain("\"role\""); // 主上游那个开场 chunk 没有漏给客户端（备用上游不发 role）
        assertThat(backup.requestCount).hasValue(1);
        assertThat(onlyUsageRow(response).get("provider")).isEqualTo("stub-backup");
    }

    @Test
    void aStreamThatBreaksAfterOutputIsNotStitchedToAnother() throws Exception {
        upstream.truncateStream = true; // 先发了 3 个字，然后没有 [DONE] 就断了

        HttpResponse<String> response = post(HA_STREAM);

        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.body()).contains("tok0", "tok2").doesNotContain("[DONE]");
        assertThat(backup.requestCount).hasValue(0); // 已经有输出了，不能再换
        Map<String, Object> usage = onlyUsageRow(response);
        assertThat(usage.get("provider")).isEqualTo("stub-openai");
        assertThat(usage.get("outcome")).isEqualTo("UPSTREAM_BROKEN");
    }

    @Test
    void whenEveryUpstreamDiesBeforeOutputTheClientGetsAnErrorStatus() throws Exception {
        upstream.breakBeforeFirstEvent = true;
        backup.breakBeforeFirstEvent = true;

        HttpResponse<String> response = post(HA_STREAM);

        // 还没写过任何东西，所以能返回真正的错误状态码，而不是一个 200 的空流
        assertThat(response.statusCode()).isEqualTo(502);
        assertThat(response.body()).contains("stream ended before its first event");
        assertThat(onlyUsageRow(response).get("outcome")).isEqualTo("UPSTREAM_UNAVAILABLE");
    }

    /** 每个请求在 usage_logs 里恰好一行：切换了几个上游都只结算一次。 */
    private Map<String, Object> onlyUsageRow(HttpResponse<String> response) throws InterruptedException {
        String requestId = response.headers().firstValue("X-Request-Id").orElseThrow();
        long deadline = System.currentTimeMillis() + 5_000;
        List<Map<String, Object>> rows = List.of();
        while (System.currentTimeMillis() < deadline) {
            rows = jdbc.queryForList("SELECT * FROM usage_logs WHERE request_id = ?", requestId);
            if (!rows.isEmpty()) {
                break;
            }
            Thread.sleep(50);
        }
        Thread.sleep(300); // 给可能的第二行一点时间出现
        rows = jdbc.queryForList("SELECT * FROM usage_logs WHERE request_id = ?", requestId);
        assertThat(rows).hasSize(1);
        return rows.get(0);
    }
}
