package com.sean.llm_gateway.api;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.micrometer.metrics.test.autoconfigure.AutoConfigureMetrics;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import com.sean.llm_gateway.TestcontainersConfiguration;
import com.sean.llm_gateway.auth.ApiKeyService;
import com.sean.llm_gateway.resilience.UpstreamHealth;

import tools.jackson.databind.json.JsonMapper;

/**
 * 端到端测试的公共部分：真的启动网关（随机端口），两个 provider 都指向同一个假上游，
 * MySQL 和 Redis 是 Testcontainers 起的真容器。每个测试类开始时创建一个有效的虚拟 key。
 *
 * 对外模型名：
 *   gpt-test    → OpenAI 协议，上游模型名 upstream-gpt，单价：输入 1 微美元/token，输出 2 微美元/token
 *   claude-test → Anthropic 协议，上游模型名 upstream-claude
 *   claude-strict → 同上，但不接受 temperature（drop-fields），并默认 max_tokens=321（request-defaults）
 *   ha-test     → 主上游 upstream（OpenAI 协议），备用上游 backup（权重 0）
 *   cross-test  → 主上游 upstream 的 Anthropic 接口，备用是 upstream 的 OpenAI 接口（跨协议切换）
 * 熔断参数调小了：最近 4 次里失败一半就熔断，方便测试。
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Import(TestcontainersConfiguration.class)
@AutoConfigureMetrics // 测试里默认不导出指标，MetricsTests 要看 /actuator/prometheus 所以打开
abstract class GatewayTestSupport {

    static final String ADMIN_TOKEN = "test-admin-token";
    static final StubUpstream upstream = StubUpstream.start();
    static final StubUpstream backup = StubUpstream.start();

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
        // 流的两个时限调短，好让"上游连着不出字"的测试几秒内跑完
        registry.add("gateway.first-event-timeout", () -> "1s");
        registry.add("gateway.stream-idle-timeout", () -> "1s");
        registry.add("gateway.models.claude-strict.provider", () -> "stub-anthropic");
        registry.add("gateway.models.claude-strict.upstream-model", () -> "upstream-claude");
        registry.add("gateway.models.claude-strict.drop-fields[0]", () -> "temperature");
        registry.add("gateway.models.claude-strict.request-defaults.max_tokens", () -> "321");
        registry.add("gateway.admin-token", () -> ADMIN_TOKEN);

        registry.add("gateway.providers.stub-backup.type", () -> "openai");
        registry.add("gateway.providers.stub-backup.base-url", () -> backup.rootUrl() + "/v1");
        registry.add("gateway.models.ha-test.targets[0].provider", () -> "stub-openai");
        registry.add("gateway.models.ha-test.targets[0].weight", () -> "1");
        registry.add("gateway.models.ha-test.targets[1].provider", () -> "stub-backup");
        registry.add("gateway.models.ha-test.targets[1].weight", () -> "0");
        registry.add("gateway.models.cross-test.targets[0].provider", () -> "stub-anthropic");
        registry.add("gateway.models.cross-test.targets[0].weight", () -> "1");
        registry.add("gateway.models.cross-test.targets[1].provider", () -> "stub-openai");
        registry.add("gateway.models.cross-test.targets[1].weight", () -> "0");
        registry.add("gateway.circuit-breaker.sliding-window-size", () -> "4");
        registry.add("gateway.circuit-breaker.minimum-number-of-calls", () -> "4");
        registry.add("gateway.circuit-breaker.wait-in-open-state", () -> "60s");
    }

    @Value("${local.server.port}")
    int port;

    @Autowired
    ApiKeyService apiKeyService;

    @Autowired
    UpstreamHealth upstreamHealth;

    /** 本测试类用的有效 key */
    String apiKey;

    final HttpClient client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
    final JsonMapper json = JsonMapper.builder().build();

    @BeforeEach
    void resetUpstreamAndEnsureKey() {
        upstream.reset();
        backup.reset();
        upstreamHealth.resetAll(); // 熔断状态不能从上一个测试带过来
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
