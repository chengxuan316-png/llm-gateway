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
        String requestHash) {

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
