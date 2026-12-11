package com.sean.llm_gateway.api;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

import org.junit.jupiter.api.Test;

import tools.jackson.databind.JsonNode;

/**
 * 失败切换和熔断的端到端测试。
 * ha-test：主上游 upstream，备用 backup。cross-test：主上游走 Anthropic 协议，备用走 OpenAI 协议。
 */
class FailoverTests extends GatewayTestSupport {

    private static final String HA = "{\"model\":\"ha-test\",\"messages\":[]}";

    @Test
    void serverErrorFailsOverToBackup() throws Exception {
        upstream.status = 503;

        HttpResponse<String> response = post(HA);

        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.body()).isEqualTo(StubUpstream.OPENAI_BODY);
        assertThat(upstream.requestCount).hasValue(1);
        assertThat(backup.requestCount).hasValue(1); // 客户端完全感知不到主上游出过错
    }

    @Test
    void rateLimitFromUpstreamAlsoFailsOver() throws Exception {
        upstream.status = 429; // 上游厂商限流了我们：换一家，而不是把 429 甩给客户端

        assertThat(post(HA).statusCode()).isEqualTo(200);
        assertThat(backup.requestCount).hasValue(1);
    }

    @Test
    void clientErrorIsNotRetried() throws Exception {
        upstream.status = 400; // 请求本身有问题，换上游也一样会错

        HttpResponse<String> response = post(HA);

        assertThat(response.statusCode()).isEqualTo(400);
        assertThat(backup.requestCount).hasValue(0);
    }

    @Test
    void streamFailsOverBeforeFirstByte() throws Exception {
        upstream.status = 500;

        HttpResponse<String> response = post("{\"model\":\"ha-test\",\"stream\":true,\"messages\":[]}");

        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.body()).contains("tok0").endsWith("data: [DONE]\n\n");
        assertThat(backup.requestCount).hasValue(1);
    }

    @Test
    void allUpstreamsFailingReturnsTheLastError() throws Exception {
        upstream.status = 503;
        backup.status = 503;

        HttpResponse<String> response = post(HA);

        assertThat(response.statusCode()).isEqualTo(503);
        assertThat(upstream.requestCount.get() + backup.requestCount.get()).isEqualTo(2);
    }

    @Test
    void openCircuitSkipsTheFailingUpstreamEntirely() throws Exception {
        upstream.status = 503;
        for (int i = 0; i < 4; i++) {
            assertThat(post(HA).statusCode()).isEqualTo(200); // 每次都是主上游失败、备用兜底
        }
        assertThat(upstream.requestCount).hasValue(4);

        // 4 次全失败 → 熔断。之后的请求不再碰主上游，直接走备用，省掉一次失败的往返
        for (int i = 0; i < 5; i++) {
            assertThat(post(HA).statusCode()).isEqualTo(200);
        }
        assertThat(upstream.requestCount).hasValue(4);
        assertThat(backup.requestCount).hasValue(9);

        HttpResponse<String> status = client.send(
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/admin/upstreams"))
                        .header("X-Admin-Token", ADMIN_TOKEN).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(status.body()).contains("\"provider\":\"stub-openai\",\"state\":\"OPEN\"");
    }

    @Test
    void allCircuitsOpenFailsFastWith503() throws Exception {
        upstream.status = 503;
        for (int i = 0; i < 4; i++) {
            post("{\"model\":\"gpt-test\",\"messages\":[]}"); // gpt-test 只有这一个上游
        }
        int callsBefore = upstream.requestCount.get();

        HttpResponse<String> response = post("{\"model\":\"gpt-test\",\"messages\":[]}");

        assertThat(response.statusCode()).isEqualTo(503);
        JsonNode error = json.readTree(response.body()).get("error");
        assertThat(error.get("code").asString()).isEqualTo("circuit_open");
        assertThat(upstream.requestCount).hasValue(callsBefore); // 熔断后根本没发请求
    }

    @Test
    void failsOverAcrossProtocols() throws Exception {
        upstream.anthropicStatus = 529; // Anthropic 过载，OpenAI 接口正常

        HttpResponse<String> response = post(
                "{\"model\":\"cross-test\",\"messages\":[{\"role\":\"user\",\"content\":\"x\"}]}");

        // 先按 Anthropic 格式发给主上游，失败后按 OpenAI 格式发给备用：每次尝试都由各自的适配器翻译
        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.body()).isEqualTo(StubUpstream.OPENAI_BODY);
        assertThat(upstream.requestCount).hasValue(2);
        assertThat(upstream.lastPath).isEqualTo("/v1/chat/completions");
    }

    @Test
    void upstreamThatCannotHandleTheRequestIsSkipped() throws Exception {
        // Claude 适配器还不支持图片输入：不报 400，而是直接跳过它，交给支持的 OpenAI 上游
        HttpResponse<String> response = post("""
                {"model":"cross-test","messages":[{"role":"user","content":[
                  {"type":"image_url","image_url":{"url":"http://x/y.png"}}]}]}""");

        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(upstream.requestCount).hasValue(1); // 只调了一次，Anthropic 接口根本没被调用
        assertThat(upstream.lastPath).isEqualTo("/v1/chat/completions");
    }
}
