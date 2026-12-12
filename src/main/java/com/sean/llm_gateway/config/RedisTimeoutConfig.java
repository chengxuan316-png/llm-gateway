package com.sean.llm_gateway.config;

import java.time.Duration;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.data.redis.autoconfigure.LettuceClientOptionsBuilderCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import io.lettuce.core.TimeoutOptions;

/**
 * Redis 的两种超时分开设。
 *
 * 运行时每条命令要短（200ms）：Redis 慢了就降级，不能让一个缓存拖住所有请求。
 * 但 Lettuce 建立连接后的握手（HELLO、选库）用的也是 spring.data.redis.timeout。机器刚启动、几个 JVM 同时起来抢 CPU 时，
 * 握手超过 200ms 很常见，key 失效广播的订阅就起不来，整个实例启动失败（多实例实验和 CI 里都遇到过）。
 *
 * 所以：spring.data.redis.timeout 设成握手用的较长时间，每条命令的超时由 TimeoutOptions 单独限定为 gateway.redis.command-timeout。
 */
@Configuration(proxyBeanMethods = false)
public class RedisTimeoutConfig {

    @Bean
    LettuceClientOptionsBuilderCustomizer commandTimeout(
            @Value("${gateway.redis.command-timeout:200ms}") Duration commandTimeout) {
        return options -> options.timeoutOptions(TimeoutOptions.enabled(commandTimeout));
    }
}
