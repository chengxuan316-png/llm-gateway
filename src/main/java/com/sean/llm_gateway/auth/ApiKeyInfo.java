package com.sean.llm_gateway.auth;

import java.time.ZoneId;

/**
 * 鉴权时需要的 key 信息，是缓存里存的东西（会序列化成 JSON 放进 Redis）。
 * 故意只放必要字段，不放哈希：缓存的 key 本身就是哈希。
 *
 * @param expiresAtEpochMs 过期时间戳（毫秒），null 表示永不过期
 */
public record ApiKeyInfo(long id, String name, String status, Long expiresAtEpochMs) {

    static ApiKeyInfo from(ApiKeyEntity entity) {
        Long expiresAt = entity.getExpiresAt() == null ? null
                : entity.getExpiresAt().atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();
        return new ApiKeyInfo(entity.getId(), entity.getName(), entity.getStatus(), expiresAt);
    }

    /** 过期要在每次请求时判断，不能只在写缓存时判断：缓存里的 key 可能在缓存期间到期。 */
    public boolean usableAt(long nowEpochMs) {
        return ApiKeyEntity.ACTIVE.equals(status) && (expiresAtEpochMs == null || nowEpochMs < expiresAtEpochMs);
    }
}
