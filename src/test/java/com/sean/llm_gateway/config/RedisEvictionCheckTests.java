package com.sean.llm_gateway.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;

import com.sean.llm_gateway.TestcontainersConfiguration;

@SpringBootTest
@Import(TestcontainersConfiguration.class)
class RedisEvictionCheckTests {

    @Autowired
    StringRedisTemplate redis;

    @AfterEach
    void restore() {
        setPolicy("noeviction");
    }

    @Test
    void acceptsPoliciesThatNeverTouchTheAccount() {
        assertThat(RedisEvictionCheck.safe("noeviction")).isTrue();
        assertThat(RedisEvictionCheck.safe("volatile-lru")).isTrue();
        assertThat(RedisEvictionCheck.safe("allkeys-lru")).isFalse();
    }

    @Test
    void refusesToStartOnAllKeysEvictionWhenRequired() {
        setPolicy("allkeys-lru");
        assertThat(new RedisEvictionCheck(redis, false).policy()).isEqualTo("allkeys-lru");
        new RedisEvictionCheck(redis, false).check(); // 只警告
        assertThatThrownBy(() -> new RedisEvictionCheck(redis, true).check())
                .hasMessageContaining("allkeys-lru");
    }

    private void setPolicy(String policy) {
        redis.execute((RedisCallback<Void>) c -> {
            c.serverCommands().setConfig("maxmemory-policy", policy);
            return null;
        });
    }
}
