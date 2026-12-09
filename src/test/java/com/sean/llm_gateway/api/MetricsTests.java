package com.sean.llm_gateway.api;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

import org.junit.jupiter.api.Test;

class MetricsTests extends GatewayTestSupport {

    private String scrape() throws Exception {
        return client.send(HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/actuator/prometheus"))
                .GET().build(), HttpResponse.BodyHandlers.ofString()).body();
    }

    @Test
    void requestsAreExposedInPrometheusFormat() throws Exception {
        post("{\"model\":\"gpt-test\",\"stream\":true,\"messages\":[]}");

        String metrics = scrape();
        assertThat(metrics).contains("gateway_requests_total{")
                .contains("model=\"gpt-test\"")
                .contains("outcome=\"OK\"");
        assertThat(metrics).contains("gateway_ttft_seconds_bucket{");        // 直方图，可以算 P99
        assertThat(metrics).contains("gateway_request_duration_seconds_bucket{");
        assertThat(metrics).contains("gateway_tokens_total{");
        assertThat(metrics).contains("gateway_inflight_requests");
        assertThat(metrics).contains("resilience4j_circuitbreaker_state{");  // 熔断器状态
    }

    @Test
    void unknownModelNamesDoNotBecomeLabels() throws Exception {
        post("{\"model\":\"made-up-model-12345\",\"messages\":[]}");

        String metrics = scrape();
        // 客户端随便填的模型名如果进了标签，攻击者换着名字请求就能把 Prometheus 撑爆
        assertThat(metrics).doesNotContain("made-up-model-12345").contains("model=\"unknown\"");
    }
}
