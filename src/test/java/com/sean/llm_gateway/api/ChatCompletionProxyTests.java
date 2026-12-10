package com.sean.llm_gateway.api;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;

import org.junit.jupiter.api.Test;

import tools.jackson.databind.JsonNode;

/**
 * 通用转发行为，用 OpenAI 协议的上游来测：透传、流式、错误、路由、客户端断开。
 */
class ChatCompletionProxyTests extends GatewayTestSupport {

    @Test
    void nonStreamResponseIsRelayedWithUpstreamModelAndKey() throws Exception {
        HttpResponse<String> response = post("{\"model\":\"gpt-test\",\"messages\":[]}");

        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.body()).isEqualTo(StubUpstream.OPENAI_BODY);
        assertThat(upstream.lastPath).isEqualTo("/v1/chat/completions");
        assertThat(upstream.lastHeaders.getFirst("Authorization")).isEqualTo("Bearer sk-openai-secret");
        assertThat(upstream.lastHeaders.getFirst("X-Request-Id"))
                .isEqualTo(response.headers().firstValue("X-Request-Id").orElseThrow());
        JsonNode sent = json.readTree(upstream.lastRequestBody);
        assertThat(sent.get("model").asString()).isEqualTo("upstream-gpt"); // 对外名字被换成了上游的真实模型名
        assertThat(sent.has("stream_options")).isFalse();
    }

    @Test
    void streamEventsAreRelayedInOrderAndUsageIsRequested() throws Exception {
        HttpResponse<String> response =
                post("{\"model\":\"gpt-test\",\"stream\":true,\"stream_options\":{\"foo\":1}}");

        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.headers().firstValue("Content-Type")).hasValueSatisfying(
                ct -> assertThat(ct).startsWith("text/event-stream"));
        String body = response.body();
        assertThat(body.indexOf("tok0")).isLessThan(body.indexOf("tok1"));
        assertThat(body.indexOf("tok2")).isLessThan(body.indexOf("\"usage\""));
        assertThat(body).endsWith("data: [DONE]\n\n");

        // 网关要求上游带 usage，同时不能弄丢客户端自己传的 stream_options 字段
        JsonNode options = json.readTree(upstream.lastRequestBody).get("stream_options");
        assertThat(options.get("include_usage").asBoolean()).isTrue();
        assertThat(options.get("foo").asInt()).isEqualTo(1);
    }

    @Test
    void upstreamErrorStatusAndBodyArePassedThrough() throws Exception {
        upstream.status = 429;

        HttpResponse<String> response = post("{\"model\":\"gpt-test\"}");

        assertThat(response.statusCode()).isEqualTo(429);
        assertThat(response.body()).contains("rate_limit_error");
    }

    @Test
    void invalidJsonIsRejectedWithoutCallingUpstream() throws Exception {
        HttpResponse<String> response = post("not json");

        assertThat(response.statusCode()).isEqualTo(400);
        assertThat(response.body()).contains("invalid_request_error");
        assertThat(upstream.lastRequestBody).isNull();
    }

    @Test
    void unknownModelReturns404WithoutCallingUpstream() throws Exception {
        HttpResponse<String> response = post("{\"model\":\"gpt-9\",\"messages\":[]}");

        assertThat(response.statusCode()).isEqualTo(404);
        assertThat(response.body()).contains("model_not_found");
        assertThat(upstream.lastRequestBody).isNull();
    }

    @Test
    void modelsEndpointListsConfiguredModels() throws Exception {
        HttpResponse<String> response = client.send(
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/v1/models"))
                        .header("Authorization", "Bearer " + apiKey).build(),
                HttpResponse.BodyHandlers.ofString());

        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.body()).contains("\"gpt-test\"").contains("\"claude-test\"");
    }

    @Test
    void clientDisconnectMidStreamCancelsUpstream() throws Exception {
        upstream.streamEvents = 500;
        upstream.eventIntervalMs = 20; // 完整流要 10 秒

        HttpResponse<InputStream> response = client.send(request("{\"model\":\"gpt-test\",\"stream\":true}"),
                HttpResponse.BodyHandlers.ofInputStream());
        try (InputStream in = response.body()) {
            BufferedReader reader = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8));
            assertThat(reader.readLine()).startsWith("data:"); // 收到第一个事件后就挂断
        }

        // 网关应该很快发现客户端断了，并主动断开上游，而不是让上游把 10 秒的输出跑完
        long deadline = System.currentTimeMillis() + 3_000;
        while (!upstream.sawClientDisconnect.get() && System.currentTimeMillis() < deadline) {
            Thread.sleep(50);
        }
        assertThat(upstream.sawClientDisconnect).isTrue();
    }

    @Test
    void truncatedUpstreamStreamIsNotTerminatedWithDone() throws Exception {
        upstream.truncateStream = true;

        HttpResponse<String> response = post("{\"model\":\"gpt-test\",\"stream\":true}");

        // 上游没发 [DONE] 就断了，网关不能替它补一个 [DONE]，否则客户端会以为回答是完整的
        assertThat(response.body()).contains("tok2").doesNotContain("[DONE]");
    }
}
