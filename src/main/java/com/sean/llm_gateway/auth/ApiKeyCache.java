package com.sean.llm_gateway.auth;

import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.github.benmanes.caffeine.cache.AsyncLoadingCache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.sean.llm_gateway.config.GatewayProperties;
import com.sean.llm_gateway.resilience.RedisGuard;

import jakarta.annotation.PreDestroy;
import tools.jackson.databind.json.JsonMapper;

/**
 * 虚拟 key 的三级查询：Caffeine（本机内存）→ Redis（所有网关实例共享）→ MySQL。
 *
 * 为什么要三级：每个请求都要鉴权，直接查 MySQL 扛不住；只用 Redis 每次也要一次网络往返；
 * 本机内存最快，但多实例之间不共享，所以要有 Redis 这一层，再用发布订阅做失效通知。
 *
 * 处理了几个经典缓存问题：
 * - 缓存穿透（拿不存在的 key 反复请求，每次都打到 DB）：把"不存在"也缓存起来（negative cache）
 * - 缓存击穿（热点 key 过期瞬间大量并发一起查 DB）：Caffeine 对同一个 key 只发起一次加载，其他请求等结果
 * - 缓存雪崩（大量 key 同时过期）：Redis 过期时间加随机抖动
 * - Redis 故障：查 Redis 失败就跳过它直接查 MySQL，鉴权不能因为缓存挂了而整体不可用；
 *   连续失败后 RedisGuard 熔断，直接跳过 Redis，连超时都不用等
 */
@Component
public class ApiKeyCache {

    /**
     * 带版本号：缓存的 JSON 结构变了（比如 P2 加了限流字段），换个前缀就不会读到旧格式的数据，
     * 旧数据等它自然过期即可，不用停机清缓存。
     */
    static final String REDIS_KEY_PREFIX = "gw:apikey:v2:";
    public static final String INVALIDATE_CHANNEL = "gw:apikey:invalidate";
    static final String NOT_FOUND = "NONE";

    private static final Logger log = LoggerFactory.getLogger(ApiKeyCache.class);

    private final ApiKeyMapper mapper;
    private final StringRedisTemplate redis;
    private final RedisGuard redisGuard;
    private final JsonMapper jsonMapper;
    private final GatewayProperties.KeyCache config;
    private final ExecutorService loaderExecutor = Executors.newVirtualThreadPerTaskExecutor();

    /**
     * 用 AsyncLoadingCache 而不是同步的 LoadingCache，原因是 JDK 21 的虚拟线程 pinning：
     * 同步版本在 ConcurrentHashMap.compute 里（内部有 synchronized）执行加载函数，
     * 加载函数要查 Redis/MySQL 会阻塞，虚拟线程在 synchronized 里阻塞会钉死 carrier 线程。
     * 异步版本在 compute 里只放一个 CompletableFuture 就立刻返回，真正的加载在外面执行。
     */
    private final AsyncLoadingCache<String, Optional<ApiKeyInfo>> local;

    public ApiKeyCache(ApiKeyMapper mapper, StringRedisTemplate redis, RedisGuard redisGuard, JsonMapper jsonMapper,
                       GatewayProperties properties) {
        this.mapper = mapper;
        this.redis = redis;
        this.redisGuard = redisGuard;
        this.jsonMapper = jsonMapper;
        this.config = properties.keyCache();
        this.local = Caffeine.newBuilder()
                .maximumSize(config.localMaxSize())
                .expireAfterWrite(config.localTtl())
                .executor(loaderExecutor)
                .buildAsync(this::loadFromRedisOrDatabase);
    }

    /**
     * 按 key 的哈希查询。找不到返回 empty。
     *
     * @throws KeyLookupException Redis 和 MySQL 都查不了（比如数据库挂了）
     */
    public Optional<ApiKeyInfo> find(String keyHash) {
        try {
            return local.get(keyHash).join();
        } catch (CompletionException e) {
            throw new KeyLookupException(e.getCause());
        }
    }

    /** key 被禁用或修改后调用：删 Redis，通知所有实例（包括自己）清本地缓存。 */
    public void invalidate(String keyHash) {
        try {
            redisGuard.run(() -> {
                redis.delete(REDIS_KEY_PREFIX + keyHash);
                redis.convertAndSend(INVALIDATE_CHANNEL, keyHash);
            });
        } catch (RuntimeException e) {
            // Redis 挂了：其他实例收不到通知，只能等本地缓存自然过期（最多 localTtl）
            log.warn("could not broadcast key invalidation, other instances will expire it within {}: {}",
                    config.localTtl(), e.getMessage());
        }
        evictLocal(keyHash);
    }

    /** 收到其他实例发来的失效通知时调用。 */
    public void evictLocal(String keyHash) {
        local.synchronous().invalidate(keyHash);
    }

    // ---------------------------------------------------------------- 加载：Redis → MySQL

    private Optional<ApiKeyInfo> loadFromRedisOrDatabase(String keyHash) {
        String cached = readRedis(keyHash);
        if (cached != null) {
            return NOT_FOUND.equals(cached) ? Optional.empty()
                    : Optional.of(jsonMapper.readValue(cached, ApiKeyInfo.class));
        }
        ApiKeyEntity entity = mapper.selectOne(
                new LambdaQueryWrapper<ApiKeyEntity>().eq(ApiKeyEntity::getKeyHash, keyHash));
        Optional<ApiKeyInfo> result = Optional.ofNullable(entity).map(ApiKeyInfo::from);
        writeRedis(keyHash, result);
        return result;
    }

    private String readRedis(String keyHash) {
        try {
            return redisGuard.call(() -> redis.opsForValue().get(REDIS_KEY_PREFIX + keyHash));
        } catch (RuntimeException e) {
            log.warn("redis read failed, falling back to MySQL: {}", e.getMessage());
            return null;
        }
    }

    private void writeRedis(String keyHash, Optional<ApiKeyInfo> value) {
        try {
            String cached = value.map(jsonMapper::writeValueAsString).orElse(NOT_FOUND);
            Duration ttl = value.isPresent() ? withJitter(config.redisTtl()) : config.negativeTtl();
            redisGuard.run(() -> redis.opsForValue().set(REDIS_KEY_PREFIX + keyHash, cached, ttl));
        } catch (RuntimeException e) {
            log.warn("redis write failed, result not cached: {}", e.getMessage());
        }
    }

    /** 在基础过期时间上随机加 0~10%，让同一时间写入的缓存不会在同一时刻一起过期。 */
    private static Duration withJitter(Duration base) {
        long extraMillis = ThreadLocalRandom.current().nextLong(base.toMillis() / 10 + 1);
        return base.plusMillis(extraMillis);
    }

    @PreDestroy
    void close() {
        loaderExecutor.close();
    }

    /** Redis 和 MySQL 都没法完成查询。鉴权过滤器会把它转成 503。 */
    public static class KeyLookupException extends RuntimeException {
        KeyLookupException(Throwable cause) {
            super(cause);
        }
    }
}
