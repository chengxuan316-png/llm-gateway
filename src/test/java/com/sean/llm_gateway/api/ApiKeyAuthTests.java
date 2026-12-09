package com.sean.llm_gateway.api;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.LocalDateTime;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;

import com.sean.llm_gateway.auth.ApiKeyMapper;
import com.sean.llm_gateway.auth.ApiKeys;

import tools.jackson.databind.JsonNode;

/**
 * 虚拟 key 鉴权和管理接口的端到端测试，跑在真实的 MySQL 和 Redis 上。
 */
class ApiKeyAuthTests extends GatewayTestSupport {

    private static final String CHAT = "{\"model\":\"gpt-test\",\"messages\":[]}";

    @Autowired
    StringRedisTemplate redis;

    @Autowired
    ApiKeyMapper mapper;

    @Test
    void validKeyIsAccepted() throws Exception {
        assertThat(postWithKey(apiKey, CHAT).statusCode()).isEqualTo(200);
    }

    @Test
    void missingKeyIsRejectedWithoutCallingUpstream() throws Exception {
        HttpResponse<String> response = client.send(
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/v1/chat/completions"))
                        .POST(HttpRequest.BodyPublishers.ofString(CHAT)).build(),
                HttpResponse.BodyHandlers.ofString());

        assertThat(response.statusCode()).isEqualTo(401);
        assertThat(response.body()).contains("invalid_api_key");
        assertThat(upstream.lastRequestBody).isNull();
    }

    @Test
    void unknownKeyIsRejectedAndNegativeResultIsCached() throws Exception {
        String fake = ApiKeys.generate();

        HttpResponse<String> response = postWithKey(fake, CHAT);

        assertThat(response.statusCode()).isEqualTo(401);
        assertThat(response.body()).doesNotContain(fake); // 错误信息里只露前缀，不回显完整 key
        // "不存在"也写进了 Redis，同一个假 key 再来不会打到 MySQL（防缓存穿透）
        assertThat(redis.opsForValue().get("gw:apikey:v2:" + ApiKeys.sha256Hex(fake))).isEqualTo("NONE");
    }

    @Test
    void validKeyIsCachedInRedisAndServedEvenIfDatabaseRowDisappears() throws Exception {
        var created = apiKeyService.create("cache-test", null);
        assertThat(postWithKey(created.key(), CHAT).statusCode()).isEqualTo(200);
        assertThat(redis.opsForValue().get("gw:apikey:v2:" + ApiKeys.sha256Hex(created.key()))).contains("cache-test");

        // 直接删数据库行（绕过 service，不触发缓存失效）：仍然能通过，说明确实走的是缓存
        mapper.deleteById(created.id());
        assertThat(postWithKey(created.key(), CHAT).statusCode()).isEqualTo(200);
    }

    @Test
    void disabledKeyIsRejectedImmediately() throws Exception {
        var created = apiKeyService.create("to-disable", null);
        assertThat(postWithKey(created.key(), CHAT).statusCode()).isEqualTo(200); // 先让它进缓存

        apiKeyService.disable(created.id());

        // 禁用时删了 Redis 并清了本地缓存，下一个请求就会被拒，不用等缓存过期
        assertThat(postWithKey(created.key(), CHAT).statusCode()).isEqualTo(401);
    }

    @Test
    void expiredKeyIsRejected() throws Exception {
        var created = apiKeyService.create("expired", LocalDateTime.now().minusMinutes(1));

        assertThat(postWithKey(created.key(), CHAT).statusCode()).isEqualTo(401);
    }

    @Test
    void adminApiCreatesListsAndDisablesKeys() throws Exception {
        HttpResponse<String> created = admin("POST", "/admin/keys", "{\"name\":\"via-admin\",\"expiresInDays\":7}");
        assertThat(created.statusCode()).isEqualTo(201);
        JsonNode body = json.readTree(created.body());
        String key = body.get("key").asString();
        long id = body.get("id").asLong();
        assertThat(key).startsWith("sk-gw-");
        assertThat(postWithKey(key, CHAT).statusCode()).isEqualTo(200);

        HttpResponse<String> list = admin("GET", "/admin/keys", null);
        assertThat(list.body()).contains("via-admin").doesNotContain(key).doesNotContain("keyHash");

        assertThat(admin("POST", "/admin/keys/" + id + "/disable", "").statusCode()).isEqualTo(204);
        assertThat(postWithKey(key, CHAT).statusCode()).isEqualTo(401);
        assertThat(admin("POST", "/admin/keys/999999/disable", "").statusCode()).isEqualTo(404);
    }

    @Test
    void adminApiRequiresToken() throws Exception {
        HttpResponse<String> response = client.send(
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/admin/keys"))
                        .header("X-Admin-Token", "wrong").GET().build(),
                HttpResponse.BodyHandlers.ofString());

        assertThat(response.statusCode()).isEqualTo(401);
    }

    @Test
    void healthCheckDoesNotNeedAKey() throws Exception {
        HttpResponse<String> response = client.send(
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/actuator/health")).GET().build(),
                HttpResponse.BodyHandlers.ofString());

        assertThat(response.statusCode()).isEqualTo(200);
    }

    private HttpResponse<String> postWithKey(String key, String body) throws Exception {
        return client.send(
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/v1/chat/completions"))
                        .header("Content-Type", "application/json")
                        .header("Authorization", "Bearer " + key)
                        .POST(HttpRequest.BodyPublishers.ofString(body)).build(),
                HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> admin(String method, String path, String body) throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
                .header("X-Admin-Token", ADMIN_TOKEN)
                .header("Content-Type", "application/json");
        builder.method(method, body == null ? HttpRequest.BodyPublishers.noBody()
                : HttpRequest.BodyPublishers.ofString(body));
        return client.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }
}
