package com.sean.llm_gateway.quota;

import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.scripting.support.ResourceScriptSource;
import org.springframework.stereotype.Service;

import com.sean.llm_gateway.auth.ApiKeyEntity;
import com.sean.llm_gateway.auth.ApiKeyInfo;
import com.sean.llm_gateway.auth.ApiKeyMapper;
import com.sean.llm_gateway.config.GatewayProperties;
import com.sean.llm_gateway.provider.ResolvedRoute;
import com.sean.llm_gateway.resilience.RedisGuard;

/**
 * 限流和计费的准入与结算。
 *
 * 流程（"预扣 + 结算"，和预授权刷卡一样）：
 *   1. admit：请求发给上游之前，按预估的 token 数占用 TPM、预扣费用，同时检查 RPM 和余额
 *   2. 调上游
 *   3. settle：拿到真实 usage 后，把多占的 TPM 和多扣的钱退回去（少扣了就补扣）
 * 为什么要预扣：如果等请求结束再扣，并发的 100 个请求会同时看到"余额充足"，全部放行，结果透支。
 *
 * 实时数据都在 Redis 里，用 Lua 脚本保证原子性；MySQL 里的余额由用量日志批量同步（最终一致）。
 *
 * Redis 的 key 用了 hash tag：gw:{k42}:rpm:...，花括号里的部分决定 Redis Cluster 的分片，
 * 保证同一个 API key 的所有计数器在同一个分片上，Lua 脚本才能同时操作它们。
 */
@Service
public class QuotaService {

    private static final Logger log = LoggerFactory.getLogger(QuotaService.class);

    private static final RedisScript<List> ADMIT = script("scripts/admit.lua", List.class);
    private static final RedisScript<Long> SETTLE = script("scripts/settle.lua", Long.class);

    private final StringRedisTemplate redis;
    private final RedisGuard redisGuard;
    private final ApiKeyMapper keyMapper;
    private final long windowMillis;

    public QuotaService(StringRedisTemplate redis, RedisGuard redisGuard, ApiKeyMapper keyMapper,
                        GatewayProperties properties) {
        this.redis = redis;
        this.redisGuard = redisGuard;
        this.keyMapper = keyMapper;
        this.windowMillis = properties.quota().window().toMillis();
    }

    public enum Reason { REQUESTS, TOKENS, BALANCE }

    public sealed interface Decision permits Allowed, Rejected {
    }

    /** @param degraded Redis 不可用时降级放行，这种请求不做 Redis 结算 */
    public record Allowed(Admission admission, boolean degraded) implements Decision {
    }

    /**
     * @param limit        被触发的上限（余额不足时是当前余额）
     * @param retryAfterMs 建议客户端多久后重试；余额不足时为 0（等也没用）
     */
    public record Rejected(Reason reason, long limit, long retryAfterMs) implements Decision {
    }

    /** 准入时占用的资源，结算时据此退补。 */
    public record Admission(long keyId, boolean metered, String tpmKey, int reservedTokens, long reservedCost) {
    }

    public Decision admit(ApiKeyInfo key, ResolvedRoute route, int estimatedPromptTokens, int estimatedCompletionTokens) {
        return admit(key, route, estimatedPromptTokens, estimatedCompletionTokens, System.currentTimeMillis());
    }

    /** 时间作为参数传进来，测试时可以精确控制窗口。 */
    Decision admit(ApiKeyInfo key, ResolvedRoute route, int estimatedPromptTokens, int estimatedCompletionTokens,
                   long nowMillis) {
        int tokens = estimatedPromptTokens + estimatedCompletionTokens;
        long cost = key.metered()
                ? Pricing.costMicros(estimatedPromptTokens, estimatedCompletionTokens, route.inputPrice(), route.outputPrice())
                : 0;
        long window = nowMillis / windowMillis;
        String tag = "gw:{k" + key.id() + "}";
        List<String> keys = List.of(
                tag + ":rpm:" + window, tag + ":rpm:" + (window - 1),
                tag + ":tpm:" + window, tag + ":tpm:" + (window - 1),
                balanceKey(key.id()));
        Admission admission = new Admission(key.id(), key.metered(), keys.get(2), tokens, cost);

        try {
            List<?> result = runAdmit(keys, nowMillis, key, tokens, cost);
            if (code(result) == 3) {
                // Redis 里还没有这个 key 的余额（第一次使用、Redis 重启过、或刚充值）：从数据库加载后重试一次
                if (!loadBalance(key.id())) {
                    // 数据库里余额已经是 NULL（刚改成不计费），缓存里的 metered 还没过期：按不计费处理
                    return admit(withoutMetering(key), route, estimatedPromptTokens, estimatedCompletionTokens, nowMillis);
                }
                result = runAdmit(keys, nowMillis, key, tokens, cost);
            }
            return switch ((int) code(result)) {
                case 0 -> new Allowed(admission, false);
                case 1 -> new Rejected(Reason.REQUESTS, key.rpmLimit(), number(result, 2));
                case 2 -> new Rejected(Reason.TOKENS, key.tpmLimit(), number(result, 2));
                default -> new Rejected(Reason.BALANCE, number(result, 1), 0);
            };
        } catch (RuntimeException e) {
            // 故意选择"失败放行"（fail-open）：Redis 挂了时，宁可短时间不限流，也不能让所有请求都失败。
            // 钱不会因此算错：用量日志照样写数据库，数据库余额照样扣，只是这段时间可能透支一点
            log.warn("quota check unavailable, allowing request for key {}: {}", key.id(), e.getMessage());
            return new Allowed(admission, true);
        }
    }

    /**
     * 结算。actualTokens / actualCost 是这次请求真实（或估算）的用量。
     * Redis 失败只记日志：TPM 计数会在窗口结束时自然清零，余额以数据库为准，下次重建时会纠正。
     */
    public void settle(Allowed allowed, int actualTokens, long actualCost) {
        if (allowed.degraded()) {
            return;
        }
        Admission a = allowed.admission();
        long tokenDelta = (long) actualTokens - a.reservedTokens();
        long refund = a.metered() ? a.reservedCost() - actualCost : 0;
        try {
            redisGuard.call(() -> redis.execute(SETTLE, List.of(a.tpmKey(), balanceKey(a.keyId())),
                    String.valueOf(tokenDelta), String.valueOf(refund)));
        } catch (RuntimeException e) {
            log.warn("quota settle failed for key {}: {}", a.keyId(), e.getMessage());
        }
    }

    /** 充值或改为计费后调用：删掉 Redis 里的余额，下次请求时从数据库重新加载。 */
    public void resetBalance(long keyId) {
        try {
            redisGuard.call(() -> redis.delete(balanceKey(keyId)));
        } catch (RuntimeException e) {
            log.warn("could not reset cached balance for key {}: {}", keyId, e.getMessage());
        }
    }

    private List<?> runAdmit(List<String> keys, long nowMillis, ApiKeyInfo key, int tokens, long cost) {
        return redisGuard.call(() -> redis.execute(ADMIT, keys,
                String.valueOf(nowMillis), String.valueOf(windowMillis),
                String.valueOf(key.rpmLimit() == null ? -1 : key.rpmLimit()),
                String.valueOf(key.tpmLimit() == null ? -1 : key.tpmLimit()),
                String.valueOf(tokens), String.valueOf(cost), key.metered() ? "1" : "0"));
    }

    /** @return false 表示数据库里这个 key 不计费 */
    private boolean loadBalance(long keyId) {
        ApiKeyEntity entity = keyMapper.selectById(keyId);
        if (entity == null || entity.getBalanceMicros() == null) {
            return false;
        }
        // SETNX：多个请求同时发现余额缺失时，只有第一个写入生效，避免互相覆盖
        redisGuard.call(() -> redis.opsForValue().setIfAbsent(balanceKey(keyId),
                String.valueOf(entity.getBalanceMicros())));
        return true;
    }

    private static ApiKeyInfo withoutMetering(ApiKeyInfo key) {
        return new ApiKeyInfo(key.id(), key.name(), key.status(), key.expiresAtEpochMs(),
                key.rpmLimit(), key.tpmLimit(), false);
    }

    /** 脚本放在 resources/scripts 下单独的 .lua 文件里，比写在 Java 字符串里好读、好测。 */
    private static <T> RedisScript<T> script(String path, Class<T> resultType) {
        DefaultRedisScript<T> script = new DefaultRedisScript<>();
        script.setScriptSource(new ResourceScriptSource(new ClassPathResource(path)));
        script.setResultType(resultType);
        return script;
    }

    static String balanceKey(long keyId) {
        return "gw:{k" + keyId + "}:bal";
    }

    private static long code(List<?> result) {
        return number(result, 0);
    }

    private static long number(List<?> result, int index) {
        return ((Number) result.get(index)).longValue();
    }
}
