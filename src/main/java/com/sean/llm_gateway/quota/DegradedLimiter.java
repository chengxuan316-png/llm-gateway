package com.sean.llm_gateway.quota;

import java.time.Duration;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongSupplier;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import com.sean.llm_gateway.auth.ApiKeyInfo;
import com.sean.llm_gateway.config.GatewayProperties;
import com.sean.llm_gateway.config.GatewayProperties.Degradation.Mode;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;

/**
 * Redis 不可用时的准入：三级降级。
 *
 *   Redis 正常           Redis Lua 全局限流（QuotaService，不经过这里）
 *   Redis 短暂异常       本地保守限流 + 应急预算（LOCAL_FALLBACK）
 *   Redis 长时间不可用   暂停计费 key 的请求；不计费的 key 继续按本地限额
 *
 * 为什么不直接失败放行（改造前的做法）：多实例实验里，Redis 命令超时就让 RPM 40 的 key 放行了 42 个。
 * 对收费的大模型网关，放行就是真金白银的上游成本，不能无上限。为什么也不直接拒绝：Redis 抖一下就让所有请求失败，
 * 可用性代价太大。所以短时间内用一个保守的本地额度兜住，时间长了就停掉风险最高的计费请求。
 *
 * 本地额度怎么定：整个集群在降级期间最多放行 key 限额的 localShare（比如一半），再除以存活实例数
 * （{@link ClusterMembership}，故障前最后一次看到的实例数），每个实例拿一份。这样就算每个实例都把自己那份用满，
 * 整个集群也不超过 限额 × localShare。没设 RPM 上限的 key 按 localRpmLimit 算。
 * 应急预算同理：每个 key 每个预算窗口（默认 1 小时）整个集群最多花 emergencyBudget（按预估费用），每个实例分一份。
 *
 * 防抖动（Redis 反复断开又恢复）：
 *   - 预算按固定时间窗口算，不按故障次数。按故障算的话，Redis 每抖一次预算就清零一次，抖 10 次就能花 10 份；
 *   - 恢复有滞后：Redis 连续 recoveryPeriod（30 秒）没出错才算这次故障结束。期间再出错算同一次故障，
 *     "长时间故障"的计时不清零，抖得够久照样暂停计费请求；
 *   - 每个窗口累计降级时间有上限：每次都短于 recoveryPeriod 间隔、又很频繁的抖动，累计超过 maxDegradedPerWindow 也暂停。
 *
 * 每个 key 可以单独选策略（api_keys.degradation_mode）：FAIL_OPEN 不限流直接放行（内部测试 key、对可用性要求极高的客户）；
 * LOCAL_FALLBACK 上面这套；FAIL_CLOSED 马上拒绝（不能接受任何超额的 key）。
 *
 * 计费不受影响：降级放行的请求照常记账，账单带着待对账标记，Redis 恢复后补进 Redis 余额。
 * 这里控制的只是"故障期间最多放进多少流量、最多欠多少钱"。
 */
@Component
public class DegradedLimiter {

    private static final Logger log = LoggerFactory.getLogger(DegradedLimiter.class);
    private static final long MINUTE = 60_000;

    private final GatewayProperties.Degradation config;
    private final ClusterMembership cluster;
    private final LongSupplier clock;
    private final Counter allowed;
    private final Counter rejected;
    private final Counter paused;
    private final Counter episodes;
    private final Counter degradedSeconds;

    /** 这次故障从什么时候开始（毫秒）；0 表示没有进行中的故障 */
    private volatile long degradedSince;
    /** 最近一次 Redis 出错的时间（准入失败或心跳失败） */
    private volatile long lastFailureAt;
    /** 从什么时候起 Redis 一直是好的（第一次成功、之后没有再出错）；0 表示还没看到成功 */
    private volatile long healthySince;
    /** 当前预算窗口里，已经结束的故障累计了多久（毫秒） */
    private long finishedInWindow;
    private long finishedWindow = -1;
    private final ConcurrentHashMap<Long, KeyWindow> windows = new ConcurrentHashMap<>();

    /** 一个 key 在本实例上的本地计数：当前这一分钟的请求数和 token 数，以及当前预算窗口里的预估花费 */
    private static final class KeyWindow {
        long minute = -1;
        int requests;
        long tokens;
        long budgetWindow = -1;
        long spentMicros;
    }

    @Autowired
    public DegradedLimiter(GatewayProperties properties, ClusterMembership cluster, MeterRegistry meters) {
        this(properties.degradation(), cluster, meters, System::currentTimeMillis);
    }

    DegradedLimiter(GatewayProperties.Degradation config, ClusterMembership cluster, MeterRegistry meters,
                    LongSupplier clock) {
        this.config = config;
        this.cluster = cluster;
        this.clock = clock;
        this.allowed = Counter.builder("gateway.quota.degraded").tag("decision", "allowed").register(meters);
        this.rejected = Counter.builder("gateway.quota.degraded").tag("decision", "rejected").register(meters);
        this.paused = Counter.builder("gateway.quota.degraded").tag("decision", "paused").register(meters);
        this.episodes = Counter.builder("gateway.quota.degraded.episodes")
                .description("Redis outages seen by this instance (blips within the recovery period count once)")
                .register(meters);
        this.degradedSeconds = Counter.builder("gateway.quota.degraded.time").baseUnit("seconds")
                .description("time spent admitting without Redis").register(meters);
        meters.gauge("gateway.quota.degraded.active", this, l -> l.degradedSince == 0 ? 0 : 1);
        cluster.onHeartbeat(ok -> {
            if (ok) {
                redisHealthy();
            } else {
                redisFailed();
            }
        });
    }

    /**
     * Redis 准入成功。不马上结束故障：连续 recoveryPeriod 没有失败才算恢复，
     * 否则 Redis 每抖一次，"长时间故障"的计时就清零一次，永远到不了暂停计费请求的那一步。
     */
    public void redisHealthy() {
        if (degradedSince != 0) {
            long now = clock.getAsLong();
            if (healthySince == 0) {
                healthySince = now;
            }
            endIfRecovered(now);
        }
    }

    /** Redis 出错但没有请求要决定（心跳失败）：不开始新的故障，只打断"连续健康"的计时 */
    void redisFailed() {
        lastFailureAt = clock.getAsLong();
        healthySince = 0;
    }

    /**
     * 只有看到过成功、并且之后连续 recoveryPeriod 没有出错才结束。光是"很久没出错"不够：
     * 可能只是很久没有请求，Redis 一直是坏的（心跳会定期报告，所以没有请求时也能看到恢复）。
     */
    private synchronized void endIfRecovered(long now) {
        if (degradedSince == 0 || healthySince == 0
                || now - Math.max(healthySince, lastFailureAt) < config.recoveryPeriod().toMillis()) {
            return;
        }
        long lasted = Math.max(0, lastFailureAt - degradedSince);
        rollWindow(now);
        finishedInWindow += lasted;
        degradedSeconds.increment(lasted / 1000.0);
        log.warn("Redis is back: degraded admission lasted {}s (last failure {}s ago)", lasted / 1000,
                (now - lastFailureAt) / 1000);
        degradedSince = 0;
        healthySince = 0;
        long window = budgetWindow(now);
        windows.values().removeIf(w -> w.budgetWindow != window); // 预算还在用的留着：同一个窗口里再出故障接着算
    }

    private void rollWindow(long now) {
        long window = budgetWindow(now);
        if (finishedWindow != window) {
            finishedWindow = window;
            finishedInWindow = 0;
        }
    }

    private synchronized long degradedInWindow(long now) {
        rollWindow(now);
        return finishedInWindow + (degradedSince == 0 ? 0 : now - degradedSince);
    }

    private long budgetWindow(long now) {
        return now / config.budgetWindow().toMillis();
    }

    /** Redis 准入失败时的决定 */
    public QuotaService.Decision admit(ApiKeyInfo key, QuotaService.Admission admission, int tokens, long cost) {
        long now = clock.getAsLong();
        endIfRecovered(now); // 上一次故障之后 Redis 已经连续好了足够久：那次已经结束，这是新的一次
        lastFailureAt = now;
        healthySince = 0;
        if (degradedSince == 0) {
            synchronized (this) {
                if (degradedSince == 0) {
                    degradedSince = now;
                    episodes.increment();
                    log.warn("Redis unavailable: admitting with local limits ({} instances assumed)", cluster.instances());
                }
            }
        }
        Mode mode = modeOf(key);
        if (mode == Mode.FAIL_OPEN) {
            allowed.increment();
            return new QuotaService.Allowed(admission, true);
        }
        if (mode == Mode.FAIL_CLOSED) {
            rejected.increment();
            return new QuotaService.Rejected(QuotaService.Reason.UNAVAILABLE, 0, 5_000);
        }
        long since = degradedSince == 0 ? now : degradedSince; // 读一次：另一个线程可能刚好结束了上一次故障
        if (key.metered() && (now - since > config.maxDegradedDuration().toMillis()
                || degradedInWindow(now) > config.maxDegradedPerWindow().toMillis())) {
            // 长时间不可用，或者反复抖动累计太久：不再拿应急预算赌，暂停计费请求
            paused.increment();
            return new QuotaService.Rejected(QuotaService.Reason.UNAVAILABLE, 0, 5_000);
        }
        int instances = cluster.instances();
        int rpm = share(key.rpmLimit() == null ? config.localRpmLimit() : key.rpmLimit(), instances);
        Integer tpm = key.tpmLimit() == null ? null : share(key.tpmLimit(), instances);
        long budget = Math.max(0, (long) Math.floor(config.emergencyBudget() / (double) instances));
        KeyWindow window = windows.computeIfAbsent(key.id(), id -> new KeyWindow());
        synchronized (window) {
            long minute = now / MINUTE;
            if (window.minute != minute) {
                window.minute = minute;
                window.requests = 0;
                window.tokens = 0;
            }
            long budgetWindow = budgetWindow(now);
            if (window.budgetWindow != budgetWindow) {
                window.budgetWindow = budgetWindow;
                window.spentMicros = 0;
            }
            long retryAfter = MINUTE - now % MINUTE;
            if (window.requests + 1 > rpm) {
                rejected.increment();
                return new QuotaService.Rejected(QuotaService.Reason.REQUESTS, rpm, retryAfter);
            }
            if (tpm != null && window.tokens + tokens > tpm) {
                rejected.increment();
                return new QuotaService.Rejected(QuotaService.Reason.TOKENS, tpm, retryAfter);
            }
            if (key.metered() && window.spentMicros + cost > budget) {
                paused.increment();
                return new QuotaService.Rejected(QuotaService.Reason.UNAVAILABLE, 0, 5_000);
            }
            window.requests++;
            window.tokens += tokens;
            if (key.metered()) {
                window.spentMicros += cost;
            }
        }
        allowed.increment();
        return new QuotaService.Allowed(admission, true);
    }

    /** 整个集群降级期间放行 limit × localShare，每个实例分一份，至少 1 个（否则小限额的 key 在多实例下一个都放不进） */
    private int share(int limit, int instances) {
        return Math.max(1, (int) Math.floor(limit * config.localShare() / instances));
    }

    private Mode modeOf(ApiKeyInfo key) {
        if (key.degradationMode() != null) {
            try {
                return Mode.valueOf(key.degradationMode());
            } catch (IllegalArgumentException e) {
                log.warn("key {} has an unknown degradation mode '{}', using the default", key.id(),
                        key.degradationMode());
            }
        }
        return config.mode();
    }

    /** 管理后台展示用 */
    public record Status(boolean degraded, long degradedForSeconds, boolean recovering, long degradedInWindowSeconds) {
    }

    public Status status() {
        long now = clock.getAsLong();
        return new Status(degradedSince != 0, degradedFor().toSeconds(), degradedSince != 0 && healthySince != 0,
                degradedInWindow(now) / 1000);
    }

    boolean degraded() {
        return degradedSince != 0;
    }

    Duration degradedFor() {
        return degradedSince == 0 ? Duration.ZERO : Duration.ofMillis(clock.getAsLong() - degradedSince);
    }
}
