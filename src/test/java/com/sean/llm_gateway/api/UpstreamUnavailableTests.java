package com.sean.llm_gateway.api;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;

import com.sean.llm_gateway.TestcontainersConfiguration;
import com.sean.llm_gateway.auth.ApiKeyService;

/**
 * 上游完全连不上（端口 1 上没有服务）时，网关应该返回 502 和 OpenAI 格式的错误。
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = "gateway.providers.mock-openai.base-url=http://127.0.0.1:1/v1")
@Import(TestcontainersConfiguration.class)
class UpstreamUnavailableTests {

    @Value("${local.server.port}")
    int port;

    @Autowired
    ApiKeyService apiKeyService;

    @Test
    void returns502WhenUpstreamIsUnreachable() throws Exception {
        String key = apiKeyService.create("upstream-unavailable-test", null).key();

        HttpResponse<String> response = HttpClient.newHttpClient().send(
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/v1/chat/completions"))
                        .header("Content-Type", "application/json")
                        .header("Authorization", "Bearer " + key)
                        .POST(HttpRequest.BodyPublishers.ofString("{\"model\":\"mock-gpt\"}"))
                        .build(),
                HttpResponse.BodyHandlers.ofString());

        assertThat(response.statusCode()).isEqualTo(502);
        assertThat(response.body()).contains("upstream_unavailable").doesNotContain("upstream: null");
    }
}
