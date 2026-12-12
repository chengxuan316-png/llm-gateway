package com.sean.llm_gateway.auth;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;

import org.springframework.stereotype.Service;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.baomidou.mybatisplus.core.conditions.update.LambdaUpdateWrapper;
import com.sean.llm_gateway.quota.QuotaService;
import com.sean.llm_gateway.quota.UsageLogRepository;

/** 虚拟 key 的创建、查询、禁用、限额修改、充值和校验。 */
@Service
public class ApiKeyService {

    private final ApiKeyMapper mapper;
    private final ApiKeyCache cache;
    private final QuotaService quotaService;
    private final UsageLogRepository usage;

    public ApiKeyService(ApiKeyMapper mapper, ApiKeyCache cache, QuotaService quotaService, UsageLogRepository usage) {
        this.usage = usage;
        this.mapper = mapper;
        this.cache = cache;
        this.quotaService = quotaService;
    }

    /** 创建结果。明文 key 只在这里出现一次，之后系统里只剩哈希，丢了只能重新创建。 */
    public record CreatedKey(long id, String name, String key, String prefix, LocalDateTime expiresAt) {
    }

    /**
     * @param rpmLimit      每分钟请求数上限，null 不限
     * @param tpmLimit      每分钟 token 数上限，null 不限
     * @param balanceMicros 初始余额（微美元），null 表示不计费
     */
    public record KeySpec(String name, LocalDateTime expiresAt, Integer rpmLimit, Integer tpmLimit,
                          Long balanceMicros) {
    }

    public CreatedKey create(String name, LocalDateTime expiresAt) {
        return create(new KeySpec(name, expiresAt, null, null, null));
    }

    public CreatedKey create(KeySpec spec) {
        String key = ApiKeys.generate();
        ApiKeyEntity entity = new ApiKeyEntity();
        entity.setName(spec.name());
        entity.setKeyHash(ApiKeys.sha256Hex(key));
        entity.setKeyPrefix(ApiKeys.displayPrefix(key));
        entity.setStatus(ApiKeyEntity.ACTIVE);
        entity.setExpiresAt(spec.expiresAt());
        entity.setRpmLimit(spec.rpmLimit());
        entity.setTpmLimit(spec.tpmLimit());
        entity.setBalanceMicros(spec.balanceMicros());
        mapper.insert(entity);
        // 这个哈希之前可能被当成"不存在"缓存过（虽然概率几乎为零），清掉更稳妥
        cache.invalidate(entity.getKeyHash());
        return new CreatedKey(entity.getId(), spec.name(), key, entity.getKeyPrefix(), spec.expiresAt());
    }

    public List<ApiKeyEntity> list() {
        return mapper.selectList(new LambdaQueryWrapper<ApiKeyEntity>().orderByDesc(ApiKeyEntity::getId));
    }

    public Optional<ApiKeyEntity> get(long id) {
        return Optional.ofNullable(mapper.selectById(id));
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

    /**
     * 修改限流上限，null 表示不限。
     * 注意不能用 updateById：MyBatis-Plus 默认会跳过值为 null 的字段，"改成不限"就不会生效。
     */
    public boolean setLimits(long id, Integer rpmLimit, Integer tpmLimit) {
        ApiKeyEntity entity = mapper.selectById(id);
        if (entity == null) {
            return false;
        }
        mapper.update(null, new LambdaUpdateWrapper<ApiKeyEntity>()
                .eq(ApiKeyEntity::getId, id)
                .set(ApiKeyEntity::getRpmLimit, rpmLimit)
                .set(ApiKeyEntity::getTpmLimit, tpmLimit));
        cache.invalidate(entity.getKeyHash());
        return true;
    }

    /**
     * 充值。对不计费的 key 充值会让它变成计费 key（余额从 0 开始加）。
     * 余额以数据库为准：先在数据库里原子地加上金额（同时记一笔"要删 Redis 旧余额"的待办），再删掉 Redis 里的余额，
     * 下一个请求会从数据库重建（带新版本号，见 QuotaService.loadBalance）。
     * Redis 此刻不可用、没删掉：待办留着，对账任务重试；否则 Redis 会一直用不含这笔充值的旧余额。
     */
    public boolean topUp(long id, long amountMicros) {
        ApiKeyEntity entity = mapper.selectById(id);
        if (entity == null) {
            return false;
        }
        // 用 SQL 表达式 balance = balance + ? 而不是"读出来加完再写回"：后者在并发时会丢更新
        long seq = usage.topUp(id, amountMicros);
        if (quotaService.resetBalance(id)) {
            usage.balanceResetDone(id, seq);
        }
        cache.invalidate(entity.getKeyHash()); // metered 可能从 false 变成 true
        return true;
    }

    /** Redis 不可用时这个 key 的限流策略：FAIL_OPEN / LOCAL_FALLBACK / FAIL_CLOSED，null 用全局默认 */
    public boolean setDegradationMode(long id, String mode) {
        ApiKeyEntity entity = mapper.selectById(id);
        if (entity == null) {
            return false;
        }
        mapper.update(null, new LambdaUpdateWrapper<ApiKeyEntity>()
                .eq(ApiKeyEntity::getId, id)
                .set(ApiKeyEntity::getDegradationMode, mode));
        cache.invalidate(entity.getKeyHash());
        return true;
    }

    /** 校验客户端带来的明文 key：存在、启用、未过期才返回。 */
    public Optional<ApiKeyInfo> authenticate(String rawKey) {
        return cache.find(ApiKeys.sha256Hex(rawKey))
                .filter(info -> info.usableAt(System.currentTimeMillis()));
    }
}
