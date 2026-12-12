package com.sean.llm_gateway.config;

import java.math.BigDecimal;
import java.time.Duration;

import org.springframework.util.unit.DataSize;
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
 * 上游的三个时限：firstByteTimeout 等响应头；firstEventTimeout 是流式响应头到第一个有效事件
 * （文字或工具调用）的最长时间，超了就换上游；streamIdleTimeout 是出字之后两次输出之间的最长间隔，
 * 超了就结束这个流（非流式响应体读取中途停住也按它算）
 * adminToken：管理接口的口令，不配置就关闭管理接口
 */
@ConfigurationProperties(prefix = "gateway")
public record GatewayProperties(
        @DefaultValue("5s") Duration connectTimeout,
        @DefaultValue("60s") Duration firstByteTimeout,
        @DefaultValue("60s") Duration firstEventTimeout,
        @DefaultValue("30s") Duration streamIdleTimeout,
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

    /**
     * @param maxTokensField 这个上游用哪个字段名表示"最多输出多少 token"。OpenAI 新模型只认 max_completion_tokens、
     *                       拒绝 max_tokens，DeepSeek 等兼容厂商用 max_tokens。配置了就把客户端传的任意一个改写成它；
     *                       不配置就原样透传
     */
    public record Provider(ProviderType type, String baseUrl, String apiKey, String maxTokensField) {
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
     * @param requestDefaults 客户端没传时，网关替它补上的请求字段。用来吸收厂商之间的差异，
     *                        比如某些 OpenAI 推理模型在 chat/completions 上带工具调用时必须 reasoning_effort=none。
     *                        客户端自己传了就以客户端为准
     * @param dropFields      这个模型不接受、转发前要删掉的请求字段（OpenAI 格式的字段名）。
     *                        比如新版 Claude Haiku 收到 temperature 会直接 400
     */
    /**
     * @param tokenizer           上游没返回 usage 时用哪个分词器估算（o200k_base、cl100k_base），默认 o200k_base
     * @param tokenCalibration    估算值乘以这个系数：分词器和这个模型真正的分词器不一样时，用评测数据校准（默认 1）
     * @param tokenCalibrationCjk 中日韩文字部分单独的系数（这部分各家分词器差别最大），默认同 tokenCalibration
     */
    public record ModelRoute(String provider, String upstreamModel, List<Target> targets,
                             BigDecimal inputPrice, BigDecimal outputPrice, Map<String, String> requestDefaults,
                             List<String> dropFields, String tokenizer, Double tokenCalibration,
                             Double tokenCalibrationCjk) {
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
     * @param window                    限流的时间窗口（RPM/TPM 里的 "M"）
     * @param defaultCompletionTokens   请求没写 max_tokens 时，预估输出多少 token（用于预扣和 TPM 预占）
     * @param usageBatchSize            每批最多写多少条用量日志
     * @param usageFlushInterval        凑不满一批时，最长多久写一次库
     * @param usageJournalDir           用量日志的本地预写日志目录，每个网关实例一个（目录有文件锁）
     * @param usageJournalSegmentSize   日志段文件写到多大换下一个
     * @param usageJournalFsyncInterval 多久统一 fsync 一次。只影响断电时最多丢多少，kill -9 不丢
     * @param usageLegacySpillDir       旧版本的落盘目录：启动时把里面的记录导入日志
     * @param reconcileInterval         Redis 余额对账多久跑一次
     * @param reservationTimeout        预扣多久没结算就当作请求已死、退回预扣（网关进程被强杀时）。
     *                                  设短了只是会让超长请求期间少占一点余额，结算时仍按实际费用扣，账不会错
     */
    public record Quota(
            @DefaultValue("60s") Duration window,
            @DefaultValue("1024") int defaultCompletionTokens,
            @DefaultValue("500") int usageBatchSize,
            @DefaultValue("1s") Duration usageFlushInterval,
            @DefaultValue("data/usage-journal") String usageJournalDir,
            @DefaultValue("16MB") DataSize usageJournalSegmentSize,
            @DefaultValue("10ms") Duration usageJournalFsyncInterval,
            @DefaultValue("data/usage-spill") String usageLegacySpillDir,
            @DefaultValue("5s") Duration reconcileInterval,
            @DefaultValue("15m") Duration reservationTimeout,
            @DefaultValue("true") boolean usageSyncBeforeSettle,
            @DefaultValue("5s") Duration usageSettleGrace,
            @DefaultValue("5s") Duration billingProbeInterval,
            @DefaultValue("0") double estimateShadowRate) {
    }
}
