package com.sean.llm_gateway.quota;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.Cursor;
import org.springframework.data.redis.core.ScanOptions;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.scripting.support.ResourceScriptSource;
import org.springframework.stereotype.Service;

import com.sean.llm_gateway.auth.ApiKeyInfo;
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
    private static final RedisScript<Long> RECONCILE = script("scripts/reconcile.lua", Long.class);
    private static final RedisScript<Long> RELEASE = script("scripts/release.lua", Long.class);
    private static final RedisScript<Long> LOAD_BALANCE = script("scripts/load_balance.lua", Long.class);

    /** 预扣记录保留多久：比任何一个请求都长得多，过期只是兜底清理 */
    static final Duration RESERVATION_TTL = Duration.ofHours(24);
    /** "已对账"标记保留多久：比任何一条待对账记录等待的时间都长 */
    static final Duration RECONCILED_TTL = Duration.ofDays(7);

    private final StringRedisTemplate redis;
    private final RedisGuard redisGuard;
    private final UsageLogRepository usage;
    private final long windowMillis;
    private final long reservationTimeoutMillis;
    private final io.micrometer.core.instrument.Counter degradedAdmissions;

    public QuotaService(StringRedisTemplate redis, RedisGuard redisGuard, UsageLogRepository usage,
                        GatewayProperties properties) {
        this(redis, redisGuard, usage, properties, new io.micrometer.core.instrument.simple.SimpleMeterRegistry());
    }

    @org.springframework.beans.factory.annotation.Autowired
    public QuotaService(StringRedisTemplate redis, RedisGuard redisGuard, UsageLogRepository usage,
                        GatewayProperties properties, io.micrometer.core.instrument.MeterRegistry meters) {
        // 失败放行的次数：这些请求没经过限流和余额检查。多实例实验里，Redis 命令超时就会让总放行数略超 RPM
        this.degradedAdmissions = io.micrometer.core.instrument.Counter.builder("gateway.quota.admit.degraded")
                .description("Requests allowed without a rate limit or balance check because Redis was unavailable")
                .register(meters);
        this.redis = redis;
        this.redisGuard = redisGuard;
        this.usage = usage;
        this.windowMillis = properties.quota().window().toMillis();
        this.reservationTimeoutMillis = properties.quota().reservationTimeout().toMillis();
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
    public record Admission(long keyId, boolean metered, String tpmKey, int reservedTokens, long reservedCost,
                            String requestId) {
    }

    public Decision admit(ApiKeyInfo key, ResolvedRoute route, int estimatedPromptTokens, int estimatedCompletionTokens) {
        return admit(key, route, estimatedPromptTokens, estimatedCompletionTokens, UUID.randomUUID().toString());
    }

    /** @param requestId 预扣记录按它记，结算和对账都靠它找到这个请求预扣了多少 */
    public Decision admit(ApiKeyInfo key, ResolvedRoute route, int estimatedPromptTokens, int estimatedCompletionTokens,
                          String requestId) {
        return admit(key, route, estimatedPromptTokens, estimatedCompletionTokens, requestId,
                System.currentTimeMillis());
    }

    /** 时间作为参数传进来，测试时可以精确控制窗口。 */
    Decision admit(ApiKeyInfo key, ResolvedRoute route, int estimatedPromptTokens, int estimatedCompletionTokens,
                   long nowMillis) {
        return admit(key, route, estimatedPromptTokens, estimatedCompletionTokens, UUID.randomUUID().toString(),
                nowMillis);
    }

    Decision admit(ApiKeyInfo key, ResolvedRoute route, int estimatedPromptTokens, int estimatedCompletionTokens,
                   String requestId, long nowMillis) {
        int tokens = estimatedPromptTokens + estimatedCompletionTokens;
        long cost = key.metered()
                ? Pricing.costMicros(estimatedPromptTokens, estimatedCompletionTokens, route.inputPrice(), route.outputPrice())
                : 0;
        long window = nowMillis / windowMillis;
        String tag = "gw:{k" + key.id() + "}";
        List<String> keys = List.of(
                tag + ":rpm:" + window, tag + ":rpm:" + (window - 1),
                tag + ":tpm:" + window, tag + ":tpm:" + (window - 1),
                balanceKey(key.id()), reservationKey(key.id(), requestId), reservationsKey(key.id()),
                balanceVersionKey(key.id()));
        Admission admission = new Admission(key.id(), key.metered(), keys.get(2), tokens, cost, requestId);

        try {
            List<?> result = runAdmit(keys, nowMillis, key, tokens, cost, requestId);
            if (code(result) == 3) {
                // Redis 里还没有这个 key 的余额（第一次使用、Redis 重启过、或刚充值）：从数据库加载后重试一次
                if (!loadBalance(key.id())) {
                    // 数据库里余额已经是 NULL（刚改成不计费），缓存里的 metered 还没过期：按不计费处理
                    return admit(withoutMetering(key), route, estimatedPromptTokens, estimatedCompletionTokens, nowMillis);
                }
                result = runAdmit(keys, nowMillis, key, tokens, cost, requestId);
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
            degradedAdmissions.increment();
            return new Allowed(admission, true);
        }
    }

    /**
     * 结算。actualTokens / actualCost 是这次请求真实（或估算）的用量。
     *
     * @return Redis 的余额是否已经和这个请求对上了。false（降级放行的请求，或 Redis 此刻不可用）时，
     *         调用方把这个请求的用量日志标成 redis_pending，Redis 恢复后由 {@link #reconcile} 补上。
     *         TPM 计数不对账：它会在窗口结束时自然清零
     */
    public boolean settle(Allowed allowed, int actualTokens, long actualCost) {
        if (allowed.degraded()) {
            return false;
        }
        Admission a = allowed.admission();
        long tokenDelta = (long) actualTokens - a.reservedTokens();
        try {
            redisGuard.call(() -> redis.execute(SETTLE,
                    List.of(a.tpmKey(), balanceKey(a.keyId()), reservationKey(a.keyId(), a.requestId()),
                            reconciledKey(a.keyId(), a.requestId()), reservationsKey(a.keyId()),
                            balanceVersionKey(a.keyId())),
                    String.valueOf(tokenDelta), String.valueOf(a.metered() ? actualCost : 0),
                    a.metered() ? "1" : "0", String.valueOf(RESERVATION_TTL.toMillis()), a.requestId()));
            return true;
        } catch (RuntimeException e) {
            log.warn("quota settle failed for key {}, will reconcile: {}", a.keyId(), e.getMessage());
            return false;
        }
    }

    /**
     * 把一个"Redis 还欠着"的请求补进 Redis 余额。幂等：同一个请求重复调用只生效一次。
     *
     * @return true 表示这次真的补了；false 表示之前已经补过
     */
    public boolean reconcile(long keyId, String requestId, long actualCost) {
        Long applied = redisGuard.call(() -> redis.execute(RECONCILE,
                List.of(balanceKey(keyId), reservationKey(keyId, requestId), reconciledKey(keyId, requestId),
                        reservationsKey(keyId), balanceVersionKey(keyId)),
                String.valueOf(actualCost), String.valueOf(RECONCILED_TTL.toMillis()), requestId));
        return applied != null && applied == 1;
    }

    /** 充值或改为计费后调用：删掉 Redis 里的余额，下次请求时从数据库重新加载。 */
    public void resetBalance(long keyId) {
        try {
            redisGuard.call(() -> redis.delete(balanceKey(keyId)));
        } catch (RuntimeException e) {
            log.warn("could not reset cached balance for key {}: {}", keyId, e.getMessage());
        }
    }

    private List<?> runAdmit(List<String> keys, long nowMillis, ApiKeyInfo key, int tokens, long cost,
                             String requestId) {
        return redisGuard.call(() -> redis.execute(ADMIT, keys,
                String.valueOf(nowMillis), String.valueOf(windowMillis),
                String.valueOf(key.rpmLimit() == null ? -1 : key.rpmLimit()),
                String.valueOf(key.tpmLimit() == null ? -1 : key.tpmLimit()),
                String.valueOf(tokens), String.valueOf(cost), key.metered() ? "1" : "0",
                String.valueOf(RESERVATION_TTL.toMillis()),
                String.valueOf(nowMillis + reservationTimeoutMillis), requestId));
    }

    /** 一次清理退回了多少个预扣、多少钱。 */
    public record Released(int reservations, long micros) {
    }

    /**
     * 退回过期的预扣：截止时间前没有结算的请求，当作已经死了（多半是网关进程被强杀，在途请求永远不会结算）。
     * 不退的话，这些钱一直扣在 Redis 余额里，而这个 key 的余额又不会重新加载，误差永远不会消失。
     */
    public Released releaseExpired(long nowMillis) {
        int count = 0;
        long micros = 0;
        ScanOptions options = ScanOptions.scanOptions().match("gw:{k*}:resv").count(500).build();
        List<String> registries = new ArrayList<>();
        redisGuard.run(() -> {
            try (Cursor<String> cursor = redis.scan(options)) {
                cursor.forEachRemaining(registries::add);
            }
        });
        for (String registry : registries) {
            long keyId = Long.parseLong(registry.substring("gw:{k".length(), registry.indexOf('}')));
            Set<String> expired = redisGuard.call(() ->
                    redis.opsForZSet().rangeByScore(registry, Double.NEGATIVE_INFINITY, nowMillis, 0, 500));
            for (String requestId : expired == null ? Set.<String>of() : expired) {
                Long refunded = redisGuard.call(() -> redis.execute(RELEASE,
                        List.of(balanceKey(keyId), reservationKey(keyId, requestId), registry,
                                balanceVersionKey(keyId)), requestId));
                if (refunded != null && refunded > 0) {
                    count++;
                    micros += refunded;
                    log.warn("released reservation of {} micros for request {} (key {}): not settled in time",
                            refunded, requestId, keyId);
                }
            }
        }
        return new Released(count, micros);
    }

    /**
     * 从数据库加载余额。数据库余额里已经扣了还在等对账的请求，所以加载的同时把它们标成"已对账"，
     * 否则对账任务会在加载后的余额上再扣一次。余额和待对账列表在同一个事务里读，彼此一致。
     *
     * @return false 表示数据库里这个 key 不计费
     */
    private boolean loadBalance(long keyId) {
        UsageLogRepository.BalanceSnapshot snapshot = usage.balanceWithPending(keyId);
        if (snapshot.balanceMicros() == null) {
            return false;
        }
        List<String> keys = new ArrayList<>();
        keys.add(balanceKey(keyId));
        keys.add(balanceVersionKey(keyId));
        snapshot.pendingRequestIds().forEach(id -> keys.add(reconciledKey(keyId, id)));
        Long loaded = redisGuard.call(() -> redis.execute(LOAD_BALANCE, keys,
                String.valueOf(snapshot.balanceMicros()), String.valueOf(RECONCILED_TTL.toMillis())));
        if (loaded != null && loaded == 1 && !snapshot.pendingRequestIds().isEmpty()) {
            usage.clearPending(snapshot.pendingRequestIds());
        }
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

    /**
     * 余额版本：每次从数据库重新加载余额就加一。预扣记下自己扣在哪个版本上，
     * 充值（删掉余额、重新加载）时还在进行的请求，结算和退回时就不会把预扣退到新余额上
     */
    static String balanceVersionKey(long keyId) {
        return "gw:{k" + keyId + "}:balv";
    }

    /** 同一个 hash tag：和余额在同一个分片上，Lua 脚本才能一起操作 */
    static String reservationKey(long keyId, String requestId) {
        return "gw:{k" + keyId + "}:res:" + requestId;
    }

    /** 这个 key 所有在途预扣的登记表：请求 ID -> 截止时间 */
    static String reservationsKey(long keyId) {
        return "gw:{k" + keyId + "}:resv";
    }

    static String reconciledKey(long keyId, String requestId) {
        return "gw:{k" + keyId + "}:rec:" + requestId;
    }

    private static long code(List<?> result) {
        return number(result, 0);
    }

    private static long number(List<?> result, int index) {
        return ((Number) result.get(index)).longValue();
    }
}
