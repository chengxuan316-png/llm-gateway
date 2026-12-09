package com.sean.llm_gateway.config;

import java.time.Duration;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * application.yml 里 gateway.* 的配置，启动时由 Spring 绑定成不可变的 record。
 */
@ConfigurationProperties(prefix = "gateway")
public record GatewayProperties(Upstream upstream) {

    public record Upstream(
            String baseUrl,
            String apiKey,
            Duration connectTimeout,
            Duration firstByteTimeout) {
    }
}
