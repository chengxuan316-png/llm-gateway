package com.sean.llm_gateway.config;

import java.util.Properties;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

/**
 * 启动时检查 Redis 的内存淘汰策略。
 *
 * 账户（余额、预扣、已结算标记）是一个没有过期时间的 hash（见 QuotaService.balanceKey）：
 * volatile-* 策略只淘汰带过期时间的 key，noeviction 不淘汰，这两类都碰不到账户。
 * allkeys-* 会淘汰任何 key。账户整个被淘汰是安全的（标记和余额一起没了，下次从 MySQL 重建），
 * 但在途预扣登记表（resv）被单独淘汰的话，账户里的预扣就没人退了，余额一直偏低到下次重建。
 *
 * 默认只打警告（托管 Redis 常常禁用 CONFIG 命令，查不到不代表有问题）；
 * gateway.redis.require-safe-eviction=true 时，确认是 allkeys-* 就拒绝启动。
 */
@Component
public class RedisEvictionCheck {

    private static final Logger log = LoggerFactory.getLogger(RedisEvictionCheck.class);

    private final StringRedisTemplate redis;
    private final boolean required;

    public RedisEvictionCheck(StringRedisTemplate redis,
                              @Value("${gateway.redis.require-safe-eviction:false}") boolean required) {
        this.redis = redis;
        this.required = required;
    }

    /** null 表示查不到（CONFIG 被禁用、Redis 不可用） */
    String policy() {
        try {
            Properties config = redis.execute((RedisCallback<Properties>) c ->
                    c.serverCommands().getConfig("maxmemory-policy"));
            return config == null ? null : config.getProperty("maxmemory-policy");
        } catch (RuntimeException e) {
            return null;
        }
    }

    static boolean safe(String policy) {
        return policy.equals("noeviction") || policy.startsWith("volatile-");
    }

    @EventListener(ApplicationReadyEvent.class)
    public void check() {
        String policy = policy();
        if (policy == null) {
            log.warn("could not read Redis maxmemory-policy; make sure it is noeviction or volatile-*");
            return;
        }
        if (safe(policy)) {
            log.info("Redis maxmemory-policy is {}", policy);
            return;
        }
        String message = "Redis maxmemory-policy is " + policy
                + ": in-flight reservations may be evicted and held until the next balance rebuild;"
                + " use noeviction or a volatile-* policy";
        if (required) {
            throw new IllegalStateException(message);
        }
        log.warn(message);
    }
}
