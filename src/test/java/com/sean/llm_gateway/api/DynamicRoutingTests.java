package com.sean.llm_gateway.api;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.function.BooleanSupplier;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;

import com.sean.llm_gateway.config.GatewayProperties;
import com.sean.llm_gateway.provider.ModelRouter;
import com.sean.llm_gateway.provider.RouteRefresher;
import com.sean.llm_gateway.provider.RouteStore;

import tools.jackson.databind.JsonNode;

/**
 * 动态模型路由：通过管理接口增改下线模型、改权重、回滚，不重启立即生效；别的实例做的修改通过发布订阅或轮询追上；
 * 不合法的路由写不进去，数据库里存坏的一条不影响别的。
 *
 * 只动 dyn- 开头的模型：这些测试和别的测试类共用一个 Spring 上下文和数据库，不能改别人在用的模型。
 */
class DynamicRoutingTests extends GatewayTestSupport {

    @Autowired
    ModelRouter router;
    @Autowired
    RouteStore store;
    @Autowired
    RouteRefresher refresher;
    @Autowired
    StringRedisTemplate redis;
    @Autowired
    JdbcTemplate jdbc;

    @AfterEach
    void removeDynamicModels() throws Exception {
        for (String model : jdbc.queryForList("SELECT model FROM model_routes WHERE model LIKE 'dyn-%'",
                String.class)) {
            admin("DELETE", "/admin/models/" + model, null);
        }
    }

    @Test
    void aNewModelIsServedRightAwayWithoutARestart() throws Exception {
        assertThat(chat("dyn-new").statusCode()).isEqualTo(404);
        HttpResponse<String> put = admin("PUT", "/admin/models/dyn-new", """
                {"targets": [{"provider": "stub-openai", "upstreamModel": "upstream-dyn"}],
                 "inputPrice": 1.0, "outputPrice": 2.0}""");
        assertThat(put.statusCode()).isEqualTo(200);

        assertThat(chat("dyn-new").statusCode()).isEqualTo(200);
        assertThat(json.readTree(upstream.lastRequestBody).get("model").asString()).isEqualTo("upstream-dyn");
        assertThat(get("/v1/models").body()).contains("\"dyn-new\"");
        JsonNode listed = model("dyn-new");
        assertThat(listed.get("source").asString()).isEqualTo("database");
        assertThat(listed.get("targets").get(0).get("weight").asInt()).as("weight defaults to 1").isEqualTo(1);
    }

    @Test
    void anInvalidRouteIsRejectedAndNotStored() throws Exception {
        HttpResponse<String> unknown = admin("PUT", "/admin/models/dyn-bad",
                "{\"targets\": [{\"provider\": \"no-such-provider\"}]}");
        assertThat(unknown.statusCode()).isEqualTo(400);
        assertThat(unknown.body()).contains("unknown provider 'no-such-provider'");
        assertThat(admin("PUT", "/admin/models/dyn-bad",
                "{\"targets\": [{\"provider\": \"stub-openai\", \"weight\": 0}]}").statusCode()).isEqualTo(400);
        assertThat(admin("PUT", "/admin/models/dyn-bad",
                "{\"provider\": \"stub-openai\", \"strategy\": \"fastest\"}").statusCode()).isEqualTo(400);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM model_routes WHERE model = 'dyn-bad'", Integer.class))
                .isZero();
        assertThat(chat("dyn-bad").statusCode()).isEqualTo(404);
    }

    @Test
    void changingWeightsMovesTheTraffic() throws Exception {
        admin("PUT", "/admin/models/dyn-weights", """
                {"targets": [{"provider": "stub-openai", "weight": 1}, {"provider": "stub-backup", "weight": 0}]}""");
        for (int i = 0; i < 5; i++) {
            assertThat(chat("dyn-weights").statusCode()).isEqualTo(200);
        }
        assertThat(upstream.requestCount.get()).isEqualTo(5);
        assertThat(backup.requestCount.get()).isZero();

        HttpResponse<String> weights = admin("PUT", "/admin/models/dyn-weights/weights",
                "{\"stub-openai\": 0, \"stub-backup\": 1}");
        assertThat(weights.statusCode()).isEqualTo(200);
        for (int i = 0; i < 5; i++) {
            assertThat(chat("dyn-weights").statusCode()).isEqualTo(200);
        }
        assertThat(backup.requestCount.get()).isEqualTo(5);
        assertThat(upstream.requestCount.get()).isEqualTo(5);
        assertThat(admin("PUT", "/admin/models/dyn-weights/weights", "{\"stub-anthropic\": 1}").statusCode())
                .isEqualTo(400);
    }

    @Test
    void disableThenRollBack() throws Exception {
        long created = json.readTree(admin("PUT", "/admin/models/dyn-roll",
                "{\"provider\": \"stub-openai\", \"upstreamModel\": \"first\"}").body()).get("version").asLong();
        admin("PUT", "/admin/models/dyn-roll", "{\"provider\": \"stub-openai\", \"upstreamModel\": \"second\"}");
        assertThat(admin("POST", "/admin/models/dyn-roll/disable", null).statusCode()).isEqualTo(200);
        assertThat(chat("dyn-roll").statusCode()).isEqualTo(404);

        assertThat(admin("POST", "/admin/models/dyn-roll/rollback", "{\"version\": " + created + "}").statusCode())
                .isEqualTo(200);
        assertThat(chat("dyn-roll").statusCode()).isEqualTo(200);
        assertThat(json.readTree(upstream.lastRequestBody).get("model").asString()).isEqualTo("first");

        JsonNode history = json.readTree(get("/admin/models/dyn-roll/history").body());
        assertThat(history.size()).isEqualTo(4);
        assertThat(history.get(0).get("action").asString()).isEqualTo("ROLLBACK");
        assertThat(history.get(1).get("action").asString()).isEqualTo("DISABLE");
    }

    @Test
    void changesMadeOnAnotherInstanceArriveByNoticeOrByPolling() throws Exception {
        // 另一个实例改了数据库并发了通知：这里只写数据库、手动发通知，模拟"收到别人的通知"
        long version = store.put("dyn-remote", route("stub-openai"), "other-instance");
        redis.convertAndSend(RouteRefresher.CHANNEL, String.valueOf(version));
        await(() -> router.snapshot().version() >= version);
        assertThat(chat("dyn-remote").statusCode()).isEqualTo(200);

        // 通知丢了：靠定时轮询追上（默认 5 秒）
        long next = store.put("dyn-remote-2", route("stub-openai"), "other-instance");
        await(() -> router.snapshot().version() >= next);
        assertThat(chat("dyn-remote-2").statusCode()).isEqualTo(200);
    }

    @Test
    void anUnreadableRowDoesNotTakeTheRestDown() throws Exception {
        admin("PUT", "/admin/models/dyn-good", "{\"provider\": \"stub-openai\"}");
        // 有人手工改坏了一行：指向了已经不存在的厂商
        jdbc.update("""
                INSERT INTO model_routes (model, config, disabled, version) VALUES
                ('dyn-broken', JSON_OBJECT('provider', 'removed-provider'), FALSE, 0)""");
        long version = store.disable("dyn-unrelated", "test"); // 版本号加一，触发重新加载
        refresher.refresh();
        assertThat(router.snapshot().version()).isEqualTo(version);
        assertThat(chat("dyn-good").statusCode()).isEqualTo(200);
        assertThat(chat("dyn-broken").statusCode()).isEqualTo(404);
        assertThat(router.snapshot().sources().get("dyn-broken")).isEqualTo("invalid");
        assertThat(chat("gpt-test").statusCode()).isEqualTo(200);
    }

    private static GatewayProperties.ModelRoute route(String provider) {
        return new GatewayProperties.ModelRoute(null, null, List.of(new GatewayProperties.Target(provider, null, 1)),
                null, null, null, null, null, null, null, null);
    }

    private JsonNode model(String name) throws Exception {
        for (JsonNode model : json.readTree(get("/admin/models").body()).get("models")) {
            if (model.get("name").asString().equals(name)) {
                return model;
            }
        }
        throw new AssertionError("model " + name + " not listed");
    }

    private HttpResponse<String> chat(String model) throws Exception {
        return post("{\"model\":\"" + model + "\",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}");
    }

    private HttpResponse<String> get(String path) throws Exception {
        return client.send(HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
                .header("Authorization", "Bearer " + apiKey).header("X-Admin-Token", ADMIN_TOKEN).GET().build(),
                HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> admin(String method, String path, String body) throws Exception {
        return client.send(HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
                .header("X-Admin-Token", ADMIN_TOKEN).header("Content-Type", "application/json")
                .header("X-Admin-User", "test")
                .method(method, body == null ? HttpRequest.BodyPublishers.noBody()
                        : HttpRequest.BodyPublishers.ofString(body)).build(), HttpResponse.BodyHandlers.ofString());
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 10_000;
        while (!condition.getAsBoolean()) {
            assertThat(System.currentTimeMillis()).as("condition not met in time").isLessThan(deadline);
            Thread.sleep(50);
        }
    }
}
