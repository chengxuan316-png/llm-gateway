package com.sean.llm_gateway.api;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import tools.jackson.databind.json.JsonMapper;

/**
 * 端到端测试的公共部分：真的启动网关（随机端口），两个 provider 都指向同一个假上游。
 *
 * 对外模型名：
 *   gpt-test    → OpenAI 协议，上游模型名 upstream-gpt
 *   claude-test → Anthropic 协议，上游模型名 upstream-claude
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
abstract class GatewayTestSupport {

    static final StubUpstream upstream = StubUpstream.start();

    @DynamicPropertySource
    static void gatewayProperties(DynamicPropertyRegistry registry) {
        registry.add("gateway.providers.stub-openai.type", () -> "openai");
        registry.add("gateway.providers.stub-openai.base-url", () -> upstream.rootUrl() + "/v1");
        registry.add("gateway.providers.stub-openai.api-key", () -> "sk-openai-secret");
        registry.add("gateway.providers.stub-anthropic.type", () -> "anthropic");
        registry.add("gateway.providers.stub-anthropic.base-url", upstream::rootUrl);
        registry.add("gateway.providers.stub-anthropic.api-key", () -> "sk-ant-secret");
        registry.add("gateway.models.gpt-test.provider", () -> "stub-openai");
        registry.add("gateway.models.gpt-test.upstream-model", () -> "upstream-gpt");
        registry.add("gateway.models.claude-test.provider", () -> "stub-anthropic");
        registry.add("gateway.models.claude-test.upstream-model", () -> "upstream-claude");
    }

    @Value("${local.server.port}")
    int port;

    final HttpClient client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
    final JsonMapper json = JsonMapper.builder().build();

    @BeforeEach
    void resetUpstream() {
        upstream.reset();
    }

    HttpResponse<String> post(String body) throws Exception {
        return client.send(request(body), HttpResponse.BodyHandlers.ofString());
    }

    HttpRequest request(String body) {
        return HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/v1/chat/completions"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
    }
}
