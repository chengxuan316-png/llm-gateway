package com.sean.llm_gateway;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;

/** 握手超时放宽到 2 秒之后，每条命令的超时仍然是 200ms（RedisTimeoutConfig）。 */
@SpringBootTest
@Import(TestcontainersConfiguration.class)
class RedisTimeoutTests {

    @Autowired
    StringRedisTemplate redis;

    @Test
    void aSlowCommandStillTimesOutAfter200Milliseconds() {
        // 在 Redis 里空转约 600ms 的脚本
        DefaultRedisScript<Long> slow = new DefaultRedisScript<>("""
                local t = redis.call('TIME')
                local start = t[1] * 1000 + t[2] / 1000
                repeat t = redis.call('TIME') until t[1] * 1000 + t[2] / 1000 - start > 600
                return 1""", Long.class);
        long started = System.nanoTime();
        assertThatThrownBy(() -> redis.execute(slow, List.of())).isInstanceOf(QueryTimeoutException.class);
        long millis = (System.nanoTime() - started) / 1_000_000;
        assertThat(millis).isBetween(150L, 500L);
    }
}
