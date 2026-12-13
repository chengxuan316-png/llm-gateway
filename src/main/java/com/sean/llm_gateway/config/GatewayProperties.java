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
        String adminToken,
        @DefaultValue Journal journal,
        @DefaultValue Degradation degradation) {

    /** 测试用：只关心前面这些配置 */
    public GatewayProperties(Duration connectTimeout, Duration firstByteTimeout, Duration firstEventTimeout,
                             Duration streamIdleTimeout, Map<String, Provider> providers, Map<String, ModelRoute> models,
                             KeyCache keyCache, Quota quota, CircuitBreaker circuitBreaker, int maxAttempts,
                             String adminToken) {
        this(connectTimeout, firstByteTimeout, firstEventTimeout, streamIdleTimeout, providers, models, keyCache, quota,
                circuitBreaker, maxAttempts, adminToken, Journal.DEFAULT, Degradation.DEFAULT);
    }

    /**
     * 本地日志（计费记录的预写日志）的可靠性配置。
     *
     * @param durability          STRICT：记录没确认落盘（fsync 超时或失败）就不在 Redis 结算，磁盘快满或积压太久时暂停计费请求；
     *                            BEST_EFFORT：超时后照常结算、只计数告警，磁盘和积压只告警不暂停
     * @param flushTimeout        结算前等 fsync 最多多久
     * @param diskWarningThreshold  日志所在磁盘用到这个百分比就告警
     * @param diskCriticalThreshold 用到这个百分比（STRICT）暂停计费请求：再写下去，日志写不进去时账单只能走数据库
     * @param maxBacklogAge       最老一条还没写进数据库的记录等了多久（STRICT 下超过就暂停计费请求）。
     *                            "已结算"标记和余额在同一个 key 里、没有过期时间，对账的幂等不依赖它；
     *                            它限制的是数据库长时间不可用时，有多少钱只记在本机磁盘上
     */
    public record Journal(
            @DefaultValue("STRICT") Durability durability,
            @DefaultValue("1s") Duration flushTimeout,
            @DefaultValue("80") int diskWarningThreshold,
            @DefaultValue("95") int diskCriticalThreshold,
            @DefaultValue("1h") Duration maxBacklogAge) {

        public static final Journal DEFAULT = new Journal(Durability.STRICT, Duration.ofSeconds(1), 80, 95,
                Duration.ofHours(1));

        public enum Durability { STRICT, BEST_EFFORT }
    }

    /**
     * Redis 不可用时怎么限流（见 quota.DegradedLimiter）。
     *
     * @param mode                默认策略（每个 key 可以单独设置，见 api_keys.degradation_mode）：
     *                            FAIL_OPEN 不限流直接放行；LOCAL_FALLBACK 用本地的保守限额和应急预算，超过时长后暂停计费请求；
     *                            FAIL_CLOSED 立即拒绝
     * @param localShare          降级期间，整个集群放行 key 正常限额的多大比例（再按存活实例数分给每个实例）
     * @param localRpmLimit       没设 RPM 上限的 key，降级期间整个集群每分钟最多放行多少个
     * @param maxDegradedDuration 降级超过这么久就认为是长时间故障：计费 key 的请求暂停，不再靠应急预算
     * @param emergencyBudget     每个预算窗口里，降级放行的请求每个 key 整个集群最多花多少（微美元，按预估费用算），再按实例数分
     * @param assumedInstances    不知道集群有几个实例时（Redis 一启动就不可用，从没拿到过实例名单）按这么多算
     * @param recoveryPeriod      Redis 连续这么久没出错才算恢复；期间再出错算同一次故障（防抖动）
     * @param budgetWindow        应急预算按固定时间窗口算（不是按故障次数），Redis 反复抖动也只有一份预算
     * @param maxDegradedPerWindow 一个预算窗口里累计降级超过这么久，也暂停计费请求（每次都很短、但很频繁的抖动）
     */
    public record Degradation(
            @DefaultValue("LOCAL_FALLBACK") Mode mode,
            @DefaultValue("0.5") double localShare,
            @DefaultValue("60") int localRpmLimit,
            @DefaultValue("30s") Duration maxDegradedDuration,
            @DefaultValue("100000") long emergencyBudget,
            @DefaultValue("3") int assumedInstances,
            @DefaultValue("30s") Duration recoveryPeriod,
            @DefaultValue("1h") Duration budgetWindow,
            @DefaultValue("2m") Duration maxDegradedPerWindow) {

        public static final Degradation DEFAULT = new Degradation(Mode.LOCAL_FALLBACK, 0.5, 60, Duration.ofSeconds(30),
                100_000, 3, Duration.ofSeconds(30), Duration.ofHours(1), Duration.ofMinutes(2));

        public enum Mode { FAIL_OPEN, LOCAL_FALLBACK, FAIL_CLOSED }
    }

    @org.springframework.boot.context.properties.bind.ConstructorBinding
    public GatewayProperties {
        journal = journal == null ? Journal.DEFAULT : journal;
        degradation = degradation == null ? Degradation.DEFAULT : degradation;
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
     * @param strategy            首选上游怎么挑：weighted（默认，按权重随机）或 latency（最近延迟最低的，见 RoutePlan）
     */
    public record ModelRoute(String provider, String upstreamModel, List<Target> targets,
                             BigDecimal inputPrice, BigDecimal outputPrice, Map<String, String> requestDefaults,
                             List<String> dropFields, String tokenizer, Double tokenCalibration,
                             Double tokenCalibrationCjk, String strategy) {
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
