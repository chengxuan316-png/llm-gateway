package com.sean.llm_gateway.quota;

import java.time.LocalDateTime;

/**
 * 一条用量日志，对应 usage_logs 表的一行。
 *
 * @param metered        这个 key 是否计费（决定要不要同步扣数据库余额）
 * @param usageEstimated token 数是网关估算的（上游没返回 usage）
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
        LocalDateTime createdAt) {
}
