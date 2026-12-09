package com.sean.llm_gateway.auth;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;

import org.springframework.stereotype.Service;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;

/** 虚拟 key 的创建、查询、禁用和校验。 */
@Service
public class ApiKeyService {

    private final ApiKeyMapper mapper;
    private final ApiKeyCache cache;

    public ApiKeyService(ApiKeyMapper mapper, ApiKeyCache cache) {
        this.mapper = mapper;
        this.cache = cache;
    }

    /** 创建结果。明文 key 只在这里出现一次，之后系统里只剩哈希，丢了只能重新创建。 */
    public record CreatedKey(long id, String name, String key, String prefix, LocalDateTime expiresAt) {
    }

    public CreatedKey create(String name, LocalDateTime expiresAt) {
        String key = ApiKeys.generate();
        ApiKeyEntity entity = new ApiKeyEntity();
        entity.setName(name);
        entity.setKeyHash(ApiKeys.sha256Hex(key));
        entity.setKeyPrefix(ApiKeys.displayPrefix(key));
        entity.setStatus(ApiKeyEntity.ACTIVE);
        entity.setExpiresAt(expiresAt);
        mapper.insert(entity);
        // 这个哈希之前可能被当成"不存在"缓存过（虽然概率几乎为零），清掉更稳妥
        cache.invalidate(entity.getKeyHash());
        return new CreatedKey(entity.getId(), name, key, entity.getKeyPrefix(), expiresAt);
    }

    public List<ApiKeyEntity> list() {
        return mapper.selectList(new LambdaQueryWrapper<ApiKeyEntity>().orderByDesc(ApiKeyEntity::getId));
    }

    /** @return 找不到这个 id 时返回 false */
    public boolean disable(long id) {
        ApiKeyEntity entity = mapper.selectById(id);
        if (entity == null) {
            return false;
        }
        entity.setStatus(ApiKeyEntity.DISABLED);
        mapper.updateById(entity);
        // 先改数据库，再删缓存（Cache-Aside 模式的标准写法）
        cache.invalidate(entity.getKeyHash());
        return true;
    }

    /** 校验客户端带来的明文 key：存在、启用、未过期才返回。 */
    public Optional<ApiKeyInfo> authenticate(String rawKey) {
        return cache.find(ApiKeys.sha256Hex(rawKey))
                .filter(info -> info.usableAt(System.currentTimeMillis()));
    }
}
