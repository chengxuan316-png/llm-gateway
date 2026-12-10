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
        int attempts) {

    /** 旧的调用方式：Redis 已经结算、只试了一个上游。 */
    public UsageRecord(String requestId, long keyId, boolean metered, String model, String provider, boolean stream,
                       int status, String outcome, int promptTokens, int completionTokens, boolean usageEstimated,
                       long costMicros, Integer ttftMs, int latencyMs, LocalDateTime createdAt) {
        this(requestId, keyId, metered, model, provider, stream, status, outcome, promptTokens, completionTokens,
                usageEstimated, costMicros, ttftMs, latencyMs, createdAt, false, 1);
    }
}
