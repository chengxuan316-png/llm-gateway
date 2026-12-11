package com.sean.llm_gateway.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * 上游连着却不出字：回了 200 之后一直沉默，或者出了一个字之后沉默。
 * 没有时限的话，网关会一直挂着这个请求，客户端（比如旅行助手的某一轮）就一直等不到结果。
 *
 * 测试里两个时限都是 1 秒（见 GatewayTestSupport），模拟上游沉默 20 秒；每个测试 8 秒内必须结束。
 */
class StalledUpstreamTests extends GatewayTestSupport {

    private static final Duration LIMIT = Duration.ofSeconds(8);
    private static final String HA_STREAM = "{\"model\":\"ha-test\",\"stream\":true,\"messages\":[]}";

    @Autowired
    JdbcTemplate jdbc;

    @Test
    void anUpstreamSilentAfterItsHeadersIsAbandonedForTheBackup() {
        upstream.silenceAfterHeadersMs = 20_000;

        HttpResponse<String> response = assertTimeoutPreemptively(LIMIT, () -> post(HA_STREAM));

        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.body()).contains("tok0", "tok2").endsWith("data: [DONE]\n\n"); // 一份完整的回答
        assertThat(backup.requestCount).hasValue(1);
        Map<String, Object> usage = onlyUsageRow(response);
        assertThat(usage.get("provider")).isEqualTo("stub-backup");
        assertThat(usage.get("outcome")).isEqualTo("OK");
        assertThat(((Number) usage.get("attempts")).intValue()).isEqualTo(2);
    }

    @Test
    void anUpstreamSilentAfterItsFirstTokenEndsTheStreamAndSettlesOnce() {
        upstream.silenceAfterFirstTokenMs = 20_000;

        HttpResponse<String> response = assertTimeoutPreemptively(LIMIT, () -> post(HA_STREAM));

        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.body()).contains("tok0").doesNotContain("tok1").doesNotContain("[DONE]"); // 没有拼第二份
        assertThat(backup.requestCount).hasValue(0);
        Map<String, Object> usage = onlyUsageRow(response);
        assertThat(usage.get("provider")).isEqualTo("stub-openai");
        assertThat(usage.get("outcome")).isEqualTo("UPSTREAM_STALLED");
    }

    @Test
    void pingsDoNotKeepAStuckUpstreamAlive() {
        // 一直发 ping、从不出字的上游：按字节算"有动静"会永远等下去，按有效输出算才会到期
        upstream.pingOnlyForMs = 20_000;

        HttpResponse<String> response = assertTimeoutPreemptively(LIMIT,
                () -> post("{\"model\":\"claude-test\",\"stream\":true,\"messages\":[{\"role\":\"user\",\"content\":\"x\"}]}"));

        assertThat(response.statusCode()).isEqualTo(502); // claude-test 没有备用上游
        assertThat(response.body()).contains("no output within");
        assertTimeoutPreemptively(Duration.ofSeconds(3), () -> {
            while (!upstream.sawClientDisconnect.get()) {
                Thread.sleep(50); // 网关确实断开了和上游的连接：上游下一次写 ping 就失败
            }
        });
    }

    @Test
    void aSlowButSteadyStreamIsNotCutOff() {
        upstream.streamEvents = 6;
        upstream.eventIntervalMs = 400; // 每个字的间隔都短于 1 秒的时限，总时长 2.4 秒超过它

        HttpResponse<String> response = assertTimeoutPreemptively(LIMIT, () -> post(HA_STREAM));

        assertThat(response.body()).contains("tok5").endsWith("data: [DONE]\n\n");
        assertThat(onlyUsageRow(response).get("outcome")).isEqualTo("OK");
    }

    @Test
    void aNonStreamBodyThatStallsTimesOutWithoutCharging() {
        upstream.bodyStallMs = 20_000;

        HttpResponse<String> response = assertTimeoutPreemptively(LIMIT,
                () -> post("{\"model\":\"ha-test\",\"messages\":[]}"));

        assertThat(response.statusCode()).isEqualTo(504);
        Map<String, Object> usage = onlyUsageRow(response);
        assertThat(usage.get("outcome")).isEqualTo("UPSTREAM_TIMEOUT");
        assertThat(((Number) usage.get("cost_micros")).longValue()).isZero(); // 客户端什么都没拿到，不收钱
    }

    private Map<String, Object> onlyUsageRow(HttpResponse<String> response) {
        String requestId = response.headers().firstValue("X-Request-Id").orElseThrow();
        long deadline = System.currentTimeMillis() + 5_000;
        List<Map<String, Object>> rows;
        while ((rows = jdbc.queryForList("SELECT * FROM usage_logs WHERE request_id = ?", requestId)).isEmpty()) {
            assertThat(System.currentTimeMillis()).isLessThan(deadline);
            try {
                Thread.sleep(50);
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
        }
        assertThat(rows).hasSize(1);
        return rows.get(0);
    }
}
