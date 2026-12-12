package com.sean.llm_gateway.auth;

import java.time.ZoneId;

/**
 * 鉴权时需要的 key 信息，是缓存里存的东西（会序列化成 JSON 放进 Redis）。
 * 故意只放必要字段，不放哈希：缓存的 key 本身就是哈希。
 *
 * 余额本身不放在这里：余额每个请求都在变，实时值在 Redis 里，见 QuotaService。
 *
 * @param expiresAtEpochMs 过期时间戳（毫秒），null 表示永不过期
 * @param rpmLimit         每分钟最多请求数，null 不限
 * @param tpmLimit         每分钟最多 token 数，null 不限
 * @param metered          是否计费（数据库里余额不是 null）
 * @param degradationMode  Redis 不可用时的限流策略，null 用全局默认（见 quota.DegradedLimiter）
 */
public record ApiKeyInfo(long id, String name, String status, Long expiresAtEpochMs,
                         Integer rpmLimit, Integer tpmLimit, boolean metered, String degradationMode) {

    public ApiKeyInfo(long id, String name, String status, Long expiresAtEpochMs, Integer rpmLimit, Integer tpmLimit,
                      boolean metered) {
        this(id, name, status, expiresAtEpochMs, rpmLimit, tpmLimit, metered, null);
    }

    static ApiKeyInfo from(ApiKeyEntity entity) {
        Long expiresAt = entity.getExpiresAt() == null ? null
                : entity.getExpiresAt().atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();
        return new ApiKeyInfo(entity.getId(), entity.getName(), entity.getStatus(), expiresAt,
                entity.getRpmLimit(), entity.getTpmLimit(), entity.getBalanceMicros() != null,
                entity.getDegradationMode());
    }

    /** 过期要在每次请求时判断，不能只在写缓存时判断：缓存里的 key 可能在缓存期间到期。 */
    public boolean usableAt(long nowEpochMs) {
        return ApiKeyEntity.ACTIVE.equals(status) && (expiresAtEpochMs == null || nowEpochMs < expiresAtEpochMs);
    }
}
