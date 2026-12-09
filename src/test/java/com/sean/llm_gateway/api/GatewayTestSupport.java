package com.sean.llm_gateway.api;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import com.sean.llm_gateway.TestcontainersConfiguration;
import com.sean.llm_gateway.auth.ApiKeyService;

import tools.jackson.databind.json.JsonMapper;

/**
 * 端到端测试的公共部分：真的启动网关（随机端口），两个 provider 都指向同一个假上游，
 * MySQL 和 Redis 是 Testcontainers 起的真容器。每个测试类开始时创建一个有效的虚拟 key。
 *
 * 对外模型名：
 *   gpt-test    → OpenAI 协议，上游模型名 upstream-gpt，单价：输入 1 微美元/token，输出 2 微美元/token
 *   claude-test → Anthropic 协议，上游模型名 upstream-claude
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Import(TestcontainersConfiguration.class)
abstract class GatewayTestSupport {

    static final String ADMIN_TOKEN = "test-admin-token";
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
        registry.add("gateway.models.gpt-test.input-price", () -> "1.0");
        registry.add("gateway.models.gpt-test.output-price", () -> "2.0");
        registry.add("gateway.quota.usage-flush-interval", () -> "100ms");
        registry.add("gateway.models.claude-test.provider", () -> "stub-anthropic");
        registry.add("gateway.models.claude-test.upstream-model", () -> "upstream-claude");
        registry.add("gateway.admin-token", () -> ADMIN_TOKEN);
    }

    @Value("${local.server.port}")
    int port;

    @Autowired
    ApiKeyService apiKeyService;

    /** 本测试类用的有效 key */
    String apiKey;

    final HttpClient client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
    final JsonMapper json = JsonMapper.builder().build();

    @BeforeEach
    void resetUpstreamAndEnsureKey() {
        upstream.reset();
        if (apiKey == null) {
            apiKey = apiKeyService.create(getClass().getSimpleName(), null).key();
        }
    }

    HttpResponse<String> post(String body) throws Exception {
        return client.send(request(body), HttpResponse.BodyHandlers.ofString());
    }

    HttpRequest request(String body) {
        return HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/v1/chat/completions"))
                .header("Content-Type", "application/json")
                .header("Authorization", "Bearer " + apiKey)
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
    }
}
