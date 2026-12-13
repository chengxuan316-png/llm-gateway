package com.sean.llm_gateway.config;

import java.time.Duration;
import java.util.Map;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * 并发隔离（舱壁）的配置，见 {@link com.sean.llm_gateway.resilience.Bulkhead}。
 *
 * @param enabled     关掉就不做任何隔离（对照实验用）
 * @param global      整个实例同时处理的请求数上限
 * @param perKey      一个 key 同时在途的请求数上限（一个租户占满不影响别人），0 表示不限
 * @param perProvider 没单独配置的上游，同时在途的请求数上限
 * @param providers   按上游名单独配置，比如 openai: 500、deepseek: 300
 * @param maxWait     拿不到名额时最多排队等多久，超时就拒绝
 * @param maxQueue    每个舱壁最多排多少个；队列满了直接拒绝，不再等
 */
@ConfigurationProperties(prefix = "gateway.bulkhead")
public record BulkheadProperties(
        @DefaultValue("true") boolean enabled,
        @DefaultValue("2000") int global,
        @DefaultValue("200") int perKey,
        @DefaultValue("500") int perProvider,
        Map<String, Integer> providers,
        @DefaultValue("50ms") Duration maxWait,
        @DefaultValue("200") int maxQueue) {

    public static final BulkheadProperties DEFAULT = new BulkheadProperties(true, 2000, 200, 500, Map.of(),
            Duration.ofMillis(50), 200);

    public BulkheadProperties {
        providers = providers == null ? Map.of() : Map.copyOf(providers);
    }

    public int limitFor(String provider) {
        return providers.getOrDefault(provider, perProvider);
    }
}
