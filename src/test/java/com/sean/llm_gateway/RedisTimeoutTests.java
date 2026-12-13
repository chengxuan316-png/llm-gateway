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
    void aSlowCommandStillTimesOutAfter200Milliseconds() throws Exception {
        // 先把连接建好、脚本加载好：第一次调用里有握手和 NOSCRIPT 重试，冷启动的 JVM 还要做类加载和 JIT，
        // 这些都会算进计时里（CI 上测到过 519ms）。只量命令本身的超时
        DefaultRedisScript<Long> fast = new DefaultRedisScript<>("return 1", Long.class);
        for (int i = 0; i < 20; i++) {
            redis.execute(fast, List.of());
            redis.hasKey("warm-up");
        }
        // 在 Redis 里空转 3 秒的脚本：比握手超时（2 秒）还长。如果命令超时没生效、退回了 2 秒，同样会抛异常，
        // 但要等 2 秒以上；所以上限放到 1.5 秒，既不会被机器调度的抖动误伤，也分得清 200ms 和 2 秒
        DefaultRedisScript<Long> slow = new DefaultRedisScript<>("""
                local t = redis.call('TIME')
                local start = t[1] * 1000 + t[2] / 1000
                repeat t = redis.call('TIME') until t[1] * 1000 + t[2] / 1000 - start > 3000
                return 1""", Long.class);
        redis.execute(connection -> {
            connection.scriptingCommands().scriptLoad(slow.getScriptAsString().getBytes());
            return null;
        }, true);
        try {
            long started = System.nanoTime();
            assertThatThrownBy(() -> redis.execute(slow, List.of())).isInstanceOf(QueryTimeoutException.class);
            long millis = (System.nanoTime() - started) / 1_000_000;
            assertThat(millis).isBetween(150L, 1_500L);
        } finally {
            // 脚本还在 Redis 里跑，后面的测试会碰到 BUSY：它只读不写，可以直接杀掉
            awaitIdle();
        }
    }

    private void awaitIdle() throws InterruptedException {
        long deadline = System.currentTimeMillis() + 10_000;
        while (System.currentTimeMillis() < deadline) {
            try {
                redis.execute(connection -> {
                    connection.scriptingCommands().scriptKill();
                    return null;
                }, true);
            } catch (RuntimeException notBusy) {
                // NOTBUSY：已经没有在跑的脚本了；或者这次也超时了，下一轮再试
            }
            try {
                redis.hasKey("idle-check");
                return;
            } catch (RuntimeException busy) {
                Thread.sleep(100);
            }
        }
    }
}
