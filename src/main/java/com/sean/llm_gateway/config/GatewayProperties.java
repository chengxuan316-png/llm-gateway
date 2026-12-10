package com.sean.llm_gateway.config;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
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
 * quota：限流和计费参数
 * circuitBreaker：上游熔断参数；maxAttempts：一个请求最多尝试几个上游
 * adminToken：管理接口的口令，不配置就关闭管理接口
 */
@ConfigurationProperties(prefix = "gateway")
public record GatewayProperties(
        @DefaultValue("5s") Duration connectTimeout,
        @DefaultValue("60s") Duration firstByteTimeout,
        Map<String, Provider> providers,
        Map<String, ModelRoute> models,
        @DefaultValue KeyCache keyCache,
        @DefaultValue Quota quota,
        @DefaultValue CircuitBreaker circuitBreaker,
        @DefaultValue("3") int maxAttempts,
        String adminToken) {

    public GatewayProperties {
        providers = providers == null ? Map.of() : Map.copyOf(providers);
        models = models == null ? Map.of() : Map.copyOf(models);
    }

    public record Provider(ProviderType type, String baseUrl, String apiKey) {
    }

    /**
     * 一个对外模型可以由多个上游（target）提供服务，按权重分流，失败时切换到其他上游。
     * 只有一个上游时，可以用简写：直接写 provider 和 upstream-model，不写 targets。
     *
     * @param provider      简写：唯一上游的 provider 名字
     * @param upstreamModel 简写：发给厂商的真实模型名；不填就和对外的名字一样
     * @param targets       多个上游
     * @param inputPrice    对外的输入单价，美元 / 每百万 token；不填表示免费。不管实际由哪个上游服务都按这个收
     * @param outputPrice   对外的输出单价，美元 / 每百万 token；不填表示免费
     */
    public record ModelRoute(String provider, String upstreamModel, List<Target> targets,
                             BigDecimal inputPrice, BigDecimal outputPrice) {
    }

    /**
     * @param weight 流量权重。0 表示只做备用：平时不分流量，其他上游失败时才用
     */
    public record Target(String provider, String upstreamModel, @DefaultValue("1") int weight) {
    }

    /**
     * 熔断器参数（每个上游 provider 一个熔断器）。
     *
     * @param slidingWindowSize    统计最近多少次调用
     * @param minimumNumberOfCalls 至少调用多少次才开始计算失败率（避免刚启动时一次失败就熔断）
     * @param failureRateThreshold 失败率达到多少（百分比）就熔断
     * @param waitInOpenState      熔断后等多久进入半开状态，放少量请求试探上游是否恢复
     * @param permittedCallsInHalfOpenState 半开状态放多少个试探请求
     */
    public record CircuitBreaker(
            @DefaultValue("20") int slidingWindowSize,
            @DefaultValue("10") int minimumNumberOfCalls,
            @DefaultValue("50") float failureRateThreshold,
            @DefaultValue("30s") Duration waitInOpenState,
            @DefaultValue("3") int permittedCallsInHalfOpenState) {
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

    /**
     * @param window                  限流的时间窗口（RPM/TPM 里的 "M"）
     * @param defaultCompletionTokens 请求没写 max_tokens 时，预估输出多少 token（用于预扣和 TPM 预占）
     * @param usageQueueCapacity      用量日志内存队列的容量；满了会丢弃并告警，不阻塞请求
     * @param usageBatchSize          每批最多写多少条用量日志
     * @param usageFlushInterval      队列不满一批时，最长多久写一次库
     * @param usageRetryAttempts      一批写库失败后最多重试几次（不含第一次）
     * @param usageRetryBackoff       第一次重试前等多久，之后每次翻倍（指数退避）
     * @param usageSpillDir           重试也失败时，这一批落到这个本地目录，数据库恢复后补写
     * @param usageSpillReplayInterval 多久检查一次有没有待补写的文件
     * @param reconcileInterval        Redis 余额对账多久跑一次
     */
    public record Quota(
            @DefaultValue("60s") Duration window,
            @DefaultValue("1024") int defaultCompletionTokens,
            @DefaultValue("10000") int usageQueueCapacity,
            @DefaultValue("500") int usageBatchSize,
            @DefaultValue("1s") Duration usageFlushInterval,
            @DefaultValue("3") int usageRetryAttempts,
            @DefaultValue("200ms") Duration usageRetryBackoff,
            @DefaultValue("data/usage-spill") String usageSpillDir,
            @DefaultValue("30s") Duration usageSpillReplayInterval,
            @DefaultValue("5s") Duration reconcileInterval) {
    }
}
