package com.sean.llm_gateway.config;

import java.time.Duration;
import java.util.Map;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

import com.sean.llm_gateway.provider.ProviderType;

/**
 * application.yml 里 gateway.* 的配置，启动时由 Spring 绑定成不可变的 record。
 *
 * providers：有哪些上游厂商（类型、地址、密钥）
 * models：对外暴露的模型名 → 由哪个厂商的哪个模型来服务
 */
@ConfigurationProperties(prefix = "gateway")
public record GatewayProperties(
        @DefaultValue("5s") Duration connectTimeout,
        @DefaultValue("60s") Duration firstByteTimeout,
        Map<String, Provider> providers,
        Map<String, ModelRoute> models) {

    public GatewayProperties {
        providers = providers == null ? Map.of() : Map.copyOf(providers);
        models = models == null ? Map.of() : Map.copyOf(models);
    }

    public record Provider(ProviderType type, String baseUrl, String apiKey) {
    }

    /**
     * @param provider      providers 里的名字
     * @param upstreamModel 发给厂商的真实模型名；不填就和对外的名字一样
     */
    public record ModelRoute(String provider, String upstreamModel) {
    }
}
