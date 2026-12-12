package com.sean.llm_gateway.quota;

import java.time.LocalDateTime;

/**
 * 一条用量日志，对应 usage_logs 表的一行。
 *
 * @param metered        这个 key 是否计费（决定要不要同步扣数据库余额）
 * @param usageEstimated token 数是网关估算的（上游没返回 usage）
 * @param redisPending   Redis 余额还没结算这个请求（降级放行或结算失败），等对账补上。
 *                       落盘文件里没有这个字段的旧记录读出来是 false，正好是"已结算"
 * @param attempts       试了几个上游
 * @param client         调用方自报的来源（请求头 X-Gateway-Client），没报为 null。日志里的旧记录读出来也是 null
 * @param requestHash    请求内容的指纹，用来统计完全相同的请求（见 RequestFingerprint）
 * @param estimator      估算方式（分词器和校准系数，见 TokenCalibration.label）。token 数是估算的，或者做了影子估算时才有
 * @param estPromptTokens     影子估算：上游返回了真实 usage，网关也估一遍，用来评测估算误差（抽样，平时为 null）
 * @param estCompletionTokens 同上，输出部分
 * @param outputChunks   流式响应里带输出的 chunk 数（旧的估算方式，留着对比）
 * @param redisVersion   费用扣在哪个版本的 Redis 余额上（结算结果带回来的）。入库时如果比 key 当前的版本旧，就按待对账入库
 * @param awaitSettle    只在本地日志里有意义：写这条记录时 Redis 结算还没做，后面会跟一行结算结果
 *                       （见 {@link UsageSettlement}）。写库线程据此决定 redis_pending，不写进数据库
 */
public record UsageRecord(
        String requestId,
        long keyId,
        boolean metered,
        String model,
        String provider,
        boolean stream,
        int status,
        String outcome,
        int promptTokens,
        int completionTokens,
        boolean usageEstimated,
        long costMicros,
        Integer ttftMs,
        int latencyMs,
        LocalDateTime createdAt,
        boolean redisPending,
        int attempts,
        String client,
        String requestHash,
        String estimator,
        Integer estPromptTokens,
        Integer estCompletionTokens,
        Integer outputChunks,
        Long redisVersion,
        boolean awaitSettle) {

    /** 用量的估算信息 */
    public record Estimates(String estimator, Integer promptTokens, Integer completionTokens, Integer outputChunks) {
        public static final Estimates NONE = new Estimates(null, null, null, null);
    }

    public UsageRecord(String requestId, long keyId, boolean metered, String model, String provider, boolean stream,
                       int status, String outcome, int promptTokens, int completionTokens, boolean usageEstimated,
                       long costMicros, Integer ttftMs, int latencyMs, LocalDateTime createdAt, boolean redisPending,
                       int attempts, String client, String requestHash, Estimates estimates) {
        this(requestId, keyId, metered, model, provider, stream, status, outcome, promptTokens, completionTokens,
                usageEstimated, costMicros, ttftMs, latencyMs, createdAt, redisPending, attempts, client, requestHash,
                estimates.estimator(), estimates.promptTokens(), estimates.completionTokens(), estimates.outputChunks(),
                null, false);
    }

    public UsageRecord(String requestId, long keyId, boolean metered, String model, String provider, boolean stream,
                       int status, String outcome, int promptTokens, int completionTokens, boolean usageEstimated,
                       long costMicros, Integer ttftMs, int latencyMs, LocalDateTime createdAt, boolean redisPending,
                       int attempts, String client, String requestHash) {
        this(requestId, keyId, metered, model, provider, stream, status, outcome, promptTokens, completionTokens,
                usageEstimated, costMicros, ttftMs, latencyMs, createdAt, redisPending, attempts, client, requestHash,
                Estimates.NONE);
    }

    /** 结算结果确定之后的样子：redis_pending 定下来，不再等结算 */
    public UsageRecord settled(boolean redisPending) {
        return settled(redisPending, redisPending ? null : redisVersion);
    }

    /** 结算结果确定：费用扣在了 version 版本的余额上（pending 为 false 时），或者待对账 */
    public UsageRecord settled(boolean redisPending, Long version) {
        return new UsageRecord(requestId, keyId, metered, model, provider, stream, status, outcome, promptTokens,
                completionTokens, usageEstimated, costMicros, ttftMs, latencyMs, createdAt, redisPending, attempts,
                client, requestHash, estimator, estPromptTokens, estCompletionTokens, outputChunks, version, false);
    }

    /** 结算之前先记账：Redis 还没确认，redis_pending 先记成 true；awaitSettle 表示后面会有结算结果 */
    public UsageRecord beforeSettle(boolean willSettle) {
        return new UsageRecord(requestId, keyId, metered, model, provider, stream, status, outcome, promptTokens,
                completionTokens, usageEstimated, costMicros, ttftMs, latencyMs, createdAt, true, attempts,
                client, requestHash, estimator, estPromptTokens, estCompletionTokens, outputChunks, null, willSettle);
    }

    public UsageRecord(String requestId, long keyId, boolean metered, String model, String provider, boolean stream,
                       int status, String outcome, int promptTokens, int completionTokens, boolean usageEstimated,
                       long costMicros, Integer ttftMs, int latencyMs, LocalDateTime createdAt, boolean redisPending,
                       int attempts, String client) {
        this(requestId, keyId, metered, model, provider, stream, status, outcome, promptTokens, completionTokens,
                usageEstimated, costMicros, ttftMs, latencyMs, createdAt, redisPending, attempts, client, null);
    }

    public UsageRecord(String requestId, long keyId, boolean metered, String model, String provider, boolean stream,
                       int status, String outcome, int promptTokens, int completionTokens, boolean usageEstimated,
                       long costMicros, Integer ttftMs, int latencyMs, LocalDateTime createdAt, boolean redisPending,
                       int attempts) {
        this(requestId, keyId, metered, model, provider, stream, status, outcome, promptTokens, completionTokens,
                usageEstimated, costMicros, ttftMs, latencyMs, createdAt, redisPending, attempts, null, null);
    }

    /** 旧的调用方式：Redis 已经结算、只试了一个上游。 */
    public UsageRecord(String requestId, long keyId, boolean metered, String model, String provider, boolean stream,
                       int status, String outcome, int promptTokens, int completionTokens, boolean usageEstimated,
                       long costMicros, Integer ttftMs, int latencyMs, LocalDateTime createdAt) {
        this(requestId, keyId, metered, model, provider, stream, status, outcome, promptTokens, completionTokens,
                usageEstimated, costMicros, ttftMs, latencyMs, createdAt, false, 1);
    }
}
