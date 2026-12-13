package com.sean.llm_gateway.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.reset;

import java.net.http.HttpResponse;
import java.util.concurrent.CompletableFuture;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

import com.sean.llm_gateway.auth.ApiKeyService;
import com.sean.llm_gateway.quota.BalanceReconciler;
import com.sean.llm_gateway.resilience.RedisGuard;

/**
 * Redis 短暂不可用、但数据没丢：恢复后 Redis 余额和数据库余额要对得上，重复对账不能重复扣。
 *
 * 用 spy 让 RedisGuard 在"故障期间"抛连接异常，和真实断连时网关看到的一样；Redis 里的数据原样保留。
 * 覆盖四种请求：故障前准入、故障中结算的；故障中准入的；恢复后的；对账时还在进行中的。
 * 还有对账本身的重放：Redis 补上了、清标记的数据库事务却没提交，下一轮重放不会再扣一次。
 */
class BalanceReconciliationTests extends GatewayTestSupport {

    private static final long START = 1_000_000L;

    @MockitoSpyBean
    RedisGuard redisGuard;

    @Autowired
    BalanceReconciler reconciler;

    @Autowired
    com.sean.llm_gateway.quota.UsageLogRepository usageLogs;

    @Autowired
    com.sean.llm_gateway.quota.QuotaService quota;

    @Autowired
    StringRedisTemplate redis;

    @Autowired
    JdbcTemplate jdbc;

    @Test
    void afterAnOutageRedisAndTheDatabaseAgreeAndReplayingChangesNothing() throws Exception {
        ApiKeyService.CreatedKey key = apiKeyService.create(
                new ApiKeyService.KeySpec("outage", null, null, null, START));
        String stream = "{\"model\":\"gpt-test\",\"stream\":true,\"max_tokens\":200,\"messages\":[]}";
        String once = "{\"model\":\"gpt-test\",\"max_tokens\":200,\"messages\":[]}";

        // 1. 故障前准入：一个慢流式请求，预扣了 200 个输出 token 的钱，故障期间才结束（结算失败）
        upstream.streamEvents = 5;
        upstream.eventIntervalMs = 250;
        CompletableFuture<HttpResponse<String>> before = CompletableFuture.supplyAsync(() -> send(key.key(), stream));
        awaitReservations(key.id(), 1); // 已经加载余额并预扣

        // 2. 故障：Redis 连不上，数据还在
        doThrow(new RedisConnectionFailureException("down")).when(redisGuard).call(any());
        doThrow(new RedisConnectionFailureException("down")).when(redisGuard).run(any());
        assertThat(before.get().statusCode()).isEqualTo(200);
        upstream.eventIntervalMs = 0;
        assertThat(send(key.key(), once).statusCode()).isEqualTo(200); // 故障中准入：降级放行

        // 3. 恢复
        reset(redisGuard);
        assertThat(send(key.key(), once).statusCode()).isEqualTo(200);

        // 4. 对账时还有一个请求在进行：它的预扣不能被对账抹掉
        upstream.eventIntervalMs = 250;
        CompletableFuture<HttpResponse<String>> during = CompletableFuture.supplyAsync(() -> send(key.key(), stream));
        awaitReservations(key.id(), 1);
        awaitRows(key.id(), 3);
        assertThat(pending(key.id())).isEqualTo(2); // 故障前准入的 + 故障中准入的
        // 第一次对账：Redis 里补上了，但清标记的数据库事务没提交（比如数据库这时断了）。标记留着，下一轮会重放
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> usageLogs.claimPending(500, batch -> {
            batch.forEach(row -> quota.reconcile(row.keyId(), row.requestId(), row.costMicros()));
            throw new org.springframework.dao.DataAccessResourceFailureException("commit failed");
        })).isInstanceOf(org.springframework.dao.DataAccessException.class);
        assertThat(pending(key.id())).isEqualTo(2);
        // 重放：Redis 里的"已结算"标记还在（只在提交之后才删），不会再扣一次
        reconciler.reconcileOnce();
        assertThat(pending(key.id())).isZero();

        assertThat(during.get().statusCode()).isEqualTo(200);
        awaitRows(key.id(), 4);

        long spent = jdbc.queryForObject("SELECT SUM(cost_micros) FROM usage_logs WHERE key_id = ?", Long.class, key.id());
        assertThat(spent).isEqualTo(13 + 5 + 5 + 13); // 3 + 5×2，3 + 1×2，同上，3 + 5×2
        assertThat(databaseBalance(key.id())).isEqualTo(START - spent);
        assertThat(redisBalance(key.id())).isEqualTo(START - spent);

        // 5. 再对账一次：什么都不变
        reconciler.reconcileOnce();
        assertThat(redisBalance(key.id())).isEqualTo(START - spent);
        assertThat(databaseBalance(key.id())).isEqualTo(START - spent);
    }

    @Test
    void aBalanceReloadedFromTheDatabaseIsNotChargedTwice() throws Exception {
        ApiKeyService.CreatedKey key = apiKeyService.create(
                new ApiKeyService.KeySpec("reload", null, null, null, START));
        String once = "{\"model\":\"gpt-test\",\"max_tokens\":200,\"messages\":[]}";
        send(key.key(), once); // 余额加载进 Redis

        doThrow(new RedisConnectionFailureException("down")).when(redisGuard).call(any());
        doThrow(new RedisConnectionFailureException("down")).when(redisGuard).run(any());
        send(key.key(), once); // 降级放行，待对账
        reset(redisGuard);
        awaitRows(key.id(), 2);

        // Redis 丢了这个余额（比如重启没持久化）：下次准入从数据库加载，加载值已经包含那笔费用
        redis.delete(com.sean.llm_gateway.quota.QuotaService.balanceKey(key.id()));
        send(key.key(), once);
        awaitRows(key.id(), 3);
        reconciler.reconcileOnce();

        assertThat(redisBalance(key.id())).isEqualTo(databaseBalance(key.id())).isEqualTo(START - 15);
    }

    // ---------------------------------------------------------------- helpers

    private HttpResponse<String> send(String key, String body) {
        try {
            return client.send(java.net.http.HttpRequest.newBuilder(
                            java.net.URI.create("http://localhost:" + port + "/v1/chat/completions"))
                    .header("Content-Type", "application/json")
                    .header("Authorization", "Bearer " + key)
                    .POST(java.net.http.HttpRequest.BodyPublishers.ofString(body)).build(),
                    HttpResponse.BodyHandlers.ofString());
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }


    private long redisBalance(long keyId) {
        return com.sean.llm_gateway.quota.QuotaService.redisBalance(redis, keyId);
    }

    private long databaseBalance(long keyId) {
        return jdbc.queryForObject("SELECT balance_micros FROM api_keys WHERE id = ?", Long.class, keyId);
    }

    private int pending(long keyId) {
        return jdbc.queryForObject("SELECT COUNT(*) FROM usage_logs WHERE key_id = ? AND redis_pending", Integer.class, keyId);
    }

    /** 等到有 count 个请求处于"已预扣、未结算"状态。 */
    private void awaitReservations(long keyId, int count) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 5_000;
        while (redis.opsForHash().keys(com.sean.llm_gateway.quota.QuotaService.balanceKey(keyId)).stream()
                .filter(f -> f.toString().startsWith("r:")).count() < count) {
            assertThat(System.currentTimeMillis()).as("reservations for key %d", keyId).isLessThan(deadline);
            Thread.sleep(20);
        }
    }

    /** 用量行和数据库扣款在同一个事务里提交：行出现了，钱就扣了。 */
    private void awaitRows(long keyId, int count) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 5_000;
        while (jdbc.queryForObject("SELECT COUNT(*) FROM usage_logs WHERE key_id = ?", Integer.class, keyId) < count) {
            assertThat(System.currentTimeMillis()).as("usage rows for key %d", keyId).isLessThan(deadline);
            Thread.sleep(50);
        }
    }

}
