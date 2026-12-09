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
 * keyCache：虚拟 key 的多级缓存参数
 * adminToken：管理接口的口令，不配置就关闭管理接口
 */
@ConfigurationProperties(prefix = "gateway")
public record GatewayProperties(
        @DefaultValue("5s") Duration connectTimeout,
        @DefaultValue("60s") Duration firstByteTimeout,
        Map<String, Provider> providers,
        Map<String, ModelRoute> models,
        @DefaultValue KeyCache keyCache,
        String adminToken) {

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

    /**
     * @param localTtl     本地缓存（Caffeine）多久过期：也是禁用 key 后其他实例最晚多久生效的兜底时间
     * @param localMaxSize 本地缓存最多存多少个 key，防止内存无限增长
     * @param redisTtl     Redis 缓存多久过期（实际会加随机抖动，防止大量 key 同时过期）
     * @param negativeTtl  "这个 key 不存在"的结果缓存多久，防止拿假 key 反复打数据库（缓存穿透）
     */
    public record KeyCache(
            @DefaultValue("30s") Duration localTtl,
            @DefaultValue("10000") long localMaxSize,
            @DefaultValue("10m") Duration redisTtl,
            @DefaultValue("60s") Duration negativeTtl) {
    }
}
