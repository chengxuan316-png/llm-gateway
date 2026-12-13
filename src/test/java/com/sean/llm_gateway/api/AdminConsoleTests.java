package com.sean.llm_gateway.api;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

import org.junit.jupiter.api.Test;

import tools.jackson.databind.JsonNode;

/** 管理后台：页面不带口令也能打开（不含数据），它用的接口都要口令；总览接口的内容。 */
class AdminConsoleTests extends GatewayTestSupport {

    @Test
    void thePageIsServedButItsDataNeedsTheToken() throws Exception {
        HttpResponse<String> page = get("/console", null);
        assertThat(page.statusCode()).isEqualTo(200);
        assertThat(page.body()).contains("LLM Gateway 控制台");
        assertThat(get("/admin/overview", null).statusCode()).isEqualTo(401);
        assertThat(get("/admin/overview", "wrong").statusCode()).isEqualTo(401);
    }

    @Test
    void theOverviewReportsThisInstance() throws Exception {
        post("{\"model\":\"gpt-test\",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}");
        HttpResponse<String> response = get("/admin/overview", ADMIN_TOKEN);
        assertThat(response.statusCode()).isEqualTo(200);
        JsonNode o = json.readTree(response.body());
        assertThat(o.get("redis").asString()).isEqualTo("CLOSED");
        assertThat(o.get("degradation").get("degraded").asBoolean()).isFalse();
        assertThat(o.get("billing").get("acceptingMetered").asBoolean()).isTrue();
        assertThat(o.get("bulkhead").get("global").get("limit").asInt()).isPositive();
        assertThat(o.get("bulkhead").get("global").get("active").asInt()).isZero();
        assertThat(o.get("models").asInt()).isPositive();
        assertThat(o.get("upstreams").isArray()).isTrue();
    }

    private HttpResponse<String> get(String path, String token) throws Exception {
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + path)).GET();
        if (token != null) {
            request.header("X-Admin-Token", token);
        }
        return client.send(request.build(), HttpResponse.BodyHandlers.ofString());
    }
}
