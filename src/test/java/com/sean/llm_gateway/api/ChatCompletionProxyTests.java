package com.sean.llm_gateway.api;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * 端到端测试：真的启动网关（随机端口），指向一个假上游，用真实的 HTTP 请求验证转发行为。
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ChatCompletionProxyTests {

    static final StubUpstream upstream = StubUpstream.start();

    @DynamicPropertySource
    static void upstreamProperties(DynamicPropertyRegistry registry) {
        registry.add("gateway.upstream.base-url", upstream::baseUrl);
        registry.add("gateway.upstream.api-key", () -> "sk-upstream-secret");
    }

    @AfterAll
    static void stopUpstream() {
        upstream.stop();
    }

    @Value("${local.server.port}")
    int port;

    final HttpClient client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
    final JsonMapper json = JsonMapper.builder().build();

    @BeforeEach
    void resetUpstream() {
        upstream.reset();
    }

    @Test
    void nonStreamResponseIsRelayedAndUpstreamKeyIsAttached() throws Exception {
        HttpResponse<String> response = post("{\"model\":\"m\",\"messages\":[]}");

        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.body()).isEqualTo(StubUpstream.NON_STREAM_BODY);
        assertThat(upstream.lastAuthorization).isEqualTo("Bearer sk-upstream-secret");
        assertThat(json.readTree(upstream.lastRequestBody).has("stream_options")).isFalse();
    }

    @Test
    void streamEventsAreRelayedInOrderAndUsageIsRequested() throws Exception {
        HttpResponse<String> response =
                post("{\"model\":\"m\",\"stream\":true,\"stream_options\":{\"foo\":1}}");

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

        HttpResponse<String> response = post("{\"model\":\"m\"}");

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
    void clientDisconnectMidStreamCancelsUpstream() throws Exception {
        upstream.streamEvents = 500;
        upstream.eventIntervalMs = 20; // 完整流要 10 秒

        HttpResponse<InputStream> response = client.send(request("{\"model\":\"m\",\"stream\":true}"),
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

    private HttpResponse<String> post(String body) throws Exception {
        return client.send(request(body), HttpResponse.BodyHandlers.ofString());
    }

    private HttpRequest request(String body) {
        return HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/v1/chat/completions"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
    }
}
