package com.sean.llm_gateway.quota;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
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
    /**
     * "已结算"标记的兜底过期时间。正常情况下标记在账单入库（不需要对账）或对账完成之后就被显式删除，
     * 只有删除失败才靠它回收；本地日志的积压时间有上限（超过就暂停计费请求，见 UsageLogWriter），
     * 上限远小于这个时间，所以标记不会在它保护的账单入库之前过期。
     */
    static final Duration MARKER_TTL = Duration.ofDays(30);

    /** 结算的结果，见 settle.lua 的返回值 */
    public static final long NO_BALANCE = -1;
    public static final long TOO_LATE = -2;
    public static final long UNMETERED = -3;
    public static final long FAILED = Long.MIN_VALUE;

    private final StringRedisTemplate redis;
    private final RedisGuard redisGuard;
    private final UsageLogRepository usage;
    private final long windowMillis;
    private final long reservationTimeoutMillis;
    private final io.micrometer.core.instrument.Counter degradedAdmissions;
    /** Redis 不可用时的三级降级；null 时退回旧的失败放行（只在单元测试里） */
    private final DegradedLimiter degraded;

    public QuotaService(StringRedisTemplate redis, RedisGuard redisGuard, UsageLogRepository usage,
                        GatewayProperties properties) {
        this(redis, redisGuard, usage, properties, new io.micrometer.core.instrument.simple.SimpleMeterRegistry(), null);
    }

    @org.springframework.beans.factory.annotation.Autowired
    public QuotaService(StringRedisTemplate redis, RedisGuard redisGuard, UsageLogRepository usage,
                        GatewayProperties properties, io.micrometer.core.instrument.MeterRegistry meters,
                        DegradedLimiter degraded) {
        this.degraded = degraded;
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

    /** UNAVAILABLE：Redis 不可用，按降级策略拒绝（应急预算用完、故障持续太久、或者这个 key 选了 FAIL_CLOSED） */
    public enum Reason { REQUESTS, TOKENS, BALANCE, UNAVAILABLE }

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
            // Redis 里还没有这个 key 的余额（第一次使用、Redis 重启过、或刚充值）：从数据库重建后再试。
            // 重建和再试之间余额可能又被删掉（又一笔充值），所以最多重试几次，而不是把"余额不存在"当成余额不足拒绝
            for (int attempt = 0; attempt < 3 && code(result) == 3; attempt++) {
                if (!loadBalance(key.id())) {
                    // 数据库里余额已经是 NULL（刚改成不计费），缓存里的 metered 还没过期：按不计费处理
                    return admit(withoutMetering(key), route, estimatedPromptTokens, estimatedCompletionTokens, nowMillis);
                }
                result = runAdmit(keys, nowMillis, key, tokens, cost, requestId);
            }
            if (code(result) == 3) {
                throw new IllegalStateException("balance of key " + key.id() + " keeps disappearing from Redis");
            }
            if (degraded != null) {
                degraded.redisHealthy();
            }
            return switch ((int) code(result)) {
                case 0 -> new Allowed(admission, false);
                case 1 -> new Rejected(Reason.REQUESTS, key.rpmLimit(), number(result, 2));
                case 2 -> new Rejected(Reason.TOKENS, key.tpmLimit(), number(result, 2));
                default -> new Rejected(Reason.BALANCE, number(result, 1), 0);
            };
        } catch (RuntimeException e) {
            // Redis 不可用：三级降级（DegradedLimiter）。短时间内按本地保守额度和应急预算放行，时间长了暂停计费请求。
            // 钱不会因此算错：放行的请求照样记账、扣数据库余额，账单带待对账标记，Redis 恢复后补进去
            log.warn("quota check unavailable for key {}: {}", key.id(), e.getMessage());
            Decision decision = degraded == null ? new Allowed(admission, true)
                    : degraded.admit(key, admission, tokens, cost);
            if (decision instanceof Allowed) {
                degradedAdmissions.increment();
            }
            return decision;
        }
    }

    /** 不关心版本的调用方（测试）：截止时间给 1 分钟。true = 费用已经扣在 Redis 余额上（或者不计费） */
    public boolean settle(Allowed allowed, int actualTokens, long actualCost) {
        long result = settle(allowed, actualTokens, actualCost, System.currentTimeMillis() + 60_000);
        return result >= 0 || result == UNMETERED;
    }

    /**
     * 结算：把实际费用扣在 Redis 余额上，退补准入时的预扣。
     *
     * @param deadlineMillis 截止时间（Unix 毫秒）。Redis 执行脚本时已经过了就不扣（返回 {@link #TOO_LATE}），
     *                       交给对账：写库线程等结算结果有宽限期，太晚的结算可能和对账各扣一次
     * @return 费用扣在了哪个版本的余额上（>= 0）；没扣：{@link #NO_BALANCE}、{@link #TOO_LATE}、
     *         {@link #FAILED}（降级放行的请求、Redis 不可用或超时）；不计费：{@link #UNMETERED}。
     *         没扣的，账单按待对账入库，由 {@link #reconcile} 补上。TPM 计数不对账：它会在窗口结束时自然清零
     */
    public long settle(Allowed allowed, int actualTokens, long actualCost, long deadlineMillis) {
        if (allowed.degraded()) {
            return FAILED;
        }
        Admission a = allowed.admission();
        long tokenDelta = (long) actualTokens - a.reservedTokens();
        try {
            Long result = redisGuard.call(() -> redis.execute(SETTLE,
                    List.of(a.tpmKey(), balanceKey(a.keyId()), reservationKey(a.keyId(), a.requestId()),
                            reconciledKey(a.keyId(), a.requestId()), reservationsKey(a.keyId()),
                            balanceVersionKey(a.keyId())),
                    String.valueOf(tokenDelta), String.valueOf(a.metered() ? actualCost : 0),
                    a.metered() ? "1" : "0", String.valueOf(MARKER_TTL.toMillis()), a.requestId(),
                    String.valueOf(deadlineMillis)));
            return result == null ? FAILED : result;
        } catch (RuntimeException e) {
            log.warn("quota settle failed for key {}, will reconcile: {}", a.keyId(), e.getMessage());
            return FAILED;
        }
    }

    /**
     * 删掉"已结算"标记：账单已经入库且不需要对账，或者对账已经完成，标记就没用了。
     * 删不掉也没关系，标记会在 {@link #MARKER_TTL} 后过期。
     */
    public void forgetSettlements(Map<Long, List<String>> requestIdsByKey) {
        if (requestIdsByKey.isEmpty()) {
            return;
        }
        try {
            redisGuard.run(() -> requestIdsByKey.forEach((keyId, ids) -> {
                if (!ids.isEmpty()) {
                    redis.delete(ids.stream().map(id -> reconciledKey(keyId, id)).toList());
                }
            }));
        } catch (RuntimeException e) {
            log.debug("could not delete settlement markers, they will expire: {}", e.getMessage());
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
                String.valueOf(actualCost), String.valueOf(MARKER_TTL.toMillis()), requestId));
        return applied != null && applied == 1;
    }

    /**
     * 充值或改为计费后调用：删掉 Redis 里的余额，下次请求时从数据库重建。
     *
     * @return false：Redis 不可用，没删掉。调用方要留下待办（api_keys.balance_reset_seq），由对账任务重试，
     *         否则 Redis 会一直用不含这笔充值的旧余额
     */
    public boolean resetBalance(long keyId) {
        try {
            redisGuard.call(() -> redis.delete(balanceKey(keyId)));
            return true;
        } catch (RuntimeException e) {
            log.warn("could not reset cached balance for key {}, will retry: {}", keyId, e.getMessage());
            return false;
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
     * 从数据库重建 Redis 余额。
     *
     * 在一个数据库事务里：锁住 api_keys 这一行、读余额和待对账的账单、给余额分配新版本（balance_version + 1），
     * 执行 load_balance.lua，成功才提交。持有行锁期间这个 key 的账单写不进数据库（写库也锁这一行），所以：
     *   - 快照之前入库的账单，数据库余额里已经扣了；其中标着待对账的，在新版本上标成"已扣"，对账不会再扣；
     *   - 快照之后才入库的账单，它们的费用如果扣在旧版本的 Redis 余额上（版本比新版本旧），
     *     入库时被标成待对账，由对账扣在新版本上（见 UsageLogRepository.saveBatch）。
     * 两种情况都不会漏扣、也不会扣两次。
     *
     * 提交失败（Redis 已经写了新余额，数据库却回滚了）：删掉刚写的余额，下次重建。
     *
     * @return false 表示数据库里这个 key 不计费
     */
    private boolean loadBalance(long keyId) {
        try {
            return usage.reloadBalance(keyId, snapshot -> {
                List<String> keys = new ArrayList<>();
                keys.add(balanceKey(keyId));
                keys.add(balanceVersionKey(keyId));
                snapshot.pendingRequestIds().forEach(id -> keys.add(reconciledKey(keyId, id)));
                Long loaded = redisGuard.call(() -> redis.execute(LOAD_BALANCE, keys,
                        String.valueOf(snapshot.balanceMicros()), String.valueOf(snapshot.version()),
                        String.valueOf(MARKER_TTL.toMillis())));
                if (loaded != null && loaded == -1) {
                    // Redis 里的版本比数据库分配的还新（升级前 Redis 自己递增过版本）：把数据库的版本推到它前面再来
                    String current = redisGuard.call(() -> redis.opsForValue().get(balanceVersionKey(keyId)));
                    return UsageLogRepository.Reload.retryFrom(Long.parseLong(current) + 1);
                }
                return loaded != null && loaded == 1 ? UsageLogRepository.Reload.LOADED
                        : UsageLogRepository.Reload.ALREADY_LOADED;
            });
        } catch (UsageLogRepository.CommitFailedAfterLoad e) {
            try {
                redisGuard.call(() -> redis.delete(balanceKey(keyId)));
            } catch (RuntimeException ignored) {
                // 删不掉：这份余额的版本号数据库里没有，之后入库的账单按版本比较可能对不上。只能告警
                log.error("balance of key {} was loaded into Redis but the database rolled back, and it could not "
                        + "be removed again", keyId);
            }
            throw e;
        }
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
