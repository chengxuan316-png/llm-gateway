package com.sean.llm_gateway.auth;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import org.junit.jupiter.api.Test;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import com.sean.llm_gateway.config.GatewayProperties;
import com.sean.llm_gateway.resilience.RedisGuard;

import tools.jackson.databind.json.JsonMapper;

/**
 * 缓存的故障和并发行为。用 Mockito 模拟 Redis 和 MySQL，才能精确制造"Redis 挂了""DB 很慢"这类场景。
 */
class ApiKeyCacheTests {

    private final ApiKeyMapper mapper = mock(ApiKeyMapper.class);
    private final StringRedisTemplate redis = mock(StringRedisTemplate.class);
    @SuppressWarnings("unchecked")
    private final ValueOperations<String, String> values = mock(ValueOperations.class);
    private final GatewayProperties properties = new GatewayProperties(null, null, null, null, Map.of(), Map.of(),
            new GatewayProperties.KeyCache(java.time.Duration.ofSeconds(30), 1000,
                    java.time.Duration.ofMinutes(10), java.time.Duration.ofSeconds(60)),
            new GatewayProperties.Quota(java.time.Duration.ofSeconds(60), 1024, 100,
                    java.time.Duration.ofSeconds(1), "unused", org.springframework.util.unit.DataSize.ofMegabytes(16),
                    java.time.Duration.ofMillis(10), "unused", java.time.Duration.ofSeconds(5),
                    java.time.Duration.ofMinutes(15), true, java.time.Duration.ofSeconds(5),
                    java.time.Duration.ofSeconds(5), 0), null, 3, null);

    private ApiKeyCache newCache() {
        when(redis.opsForValue()).thenReturn(values);
        return new ApiKeyCache(mapper, redis, new RedisGuard(), JsonMapper.builder().build(), properties);
    }

    private static ApiKeyEntity entity(long id) {
        ApiKeyEntity entity = new ApiKeyEntity();
        entity.setId(id);
        entity.setName("k" + id);
        entity.setStatus(ApiKeyEntity.ACTIVE);
        return entity;
    }

    @Test
    void redisOutageFallsBackToDatabase() {
        ApiKeyCache cache = newCache();
        when(values.get(anyString())).thenThrow(new RedisConnectionFailureException("down"));
        org.mockito.Mockito.doThrow(new RedisConnectionFailureException("down"))
                .when(values).set(anyString(), anyString(), any(java.time.Duration.class));
        when(mapper.selectOne(any())).thenReturn(entity(1));

        Optional<ApiKeyInfo> found = cache.find("hash-1");

        assertThat(found).map(ApiKeyInfo::id).contains(1L); // Redis 挂了，照样从 MySQL 查到
    }

    @Test
    void redisCircuitBreakerStopsWaitingOnADeadRedis() {
        ApiKeyCache cache = newCache();
        java.util.concurrent.atomic.AtomicInteger redisCalls = new java.util.concurrent.atomic.AtomicInteger();
        when(values.get(anyString())).thenAnswer(invocation -> {
            redisCalls.incrementAndGet();
            throw new RedisConnectionFailureException("timed out"); // 真实情况下每次要先等 200ms 超时
        });
        org.mockito.Mockito.doThrow(new RedisConnectionFailureException("down"))
                .when(values).set(anyString(), anyString(), any(java.time.Duration.class));
        when(mapper.selectOne(any())).thenReturn(entity(1));

        for (int i = 0; i < 50; i++) {
            assertThat(cache.find("hash-" + i)).isPresent(); // 每次都能从 MySQL 查到
        }

        // 熔断前只真正调用了几次 Redis，之后 RedisGuard 直接跳过，不再等超时
        assertThat(redisCalls.get()).isLessThan(10);
    }

    @Test
    void invalidationSurvivesRedisOutage() {
        ApiKeyCache cache = newCache();
        when(redis.delete(anyString())).thenThrow(new RedisConnectionFailureException("down"));

        cache.invalidate("hash-1"); // 不抛异常：本地缓存照样清掉，其他实例靠本地 TTL 兜底
    }

    @Test
    void databaseOutageWithoutCacheIsReportedNotSwallowed() {
        ApiKeyCache cache = newCache();
        when(mapper.selectOne(any())).thenThrow(new IllegalStateException("db down"));

        // 不能把"查不了"当成"key 不存在"，更不能当成"放行"
        assertThatThrownBy(() -> cache.find("hash-2")).isInstanceOf(ApiKeyCache.KeyLookupException.class);
    }

    @Test
    void concurrentMissesForSameKeyHitDatabaseOnlyOnce() throws Exception {
        ApiKeyCache cache = newCache();
        CountDownLatch release = new CountDownLatch(1);
        when(mapper.selectOne(any())).thenAnswer(invocation -> {
            release.await(); // 让数据库查询"很慢"，保证 100 个请求都在它返回前到达
            return entity(7);
        });

        List<Future<Optional<ApiKeyInfo>>> results = new ArrayList<>();
        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < 100; i++) {
                results.add(pool.submit(() -> cache.find("hot-key")));
            }
            Thread.sleep(200);
            release.countDown();
            for (Future<Optional<ApiKeyInfo>> result : results) {
                assertThat(result.get()).map(ApiKeyInfo::id).contains(7L);
            }
        }

        // 100 个并发请求只查了一次数据库，其余都在等同一个加载结果（防缓存击穿）
        verify(mapper, times(1)).selectOne(any());
    }
}
