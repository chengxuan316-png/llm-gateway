package com.sean.llm_gateway.resilience;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.springframework.stereotype.Component;

import com.sean.llm_gateway.config.BulkheadProperties;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

/**
 * 并发隔离（舱壁）：限制同时在途的请求数，让一个慢上游或一个大租户占不满整个网关。
 *
 * 为什么需要：虚拟线程让"等上游"几乎不花线程，限制并发的就只剩连接、内存、上游配额。一个上游变慢（每个请求从 2 秒变成 60 秒），
 * 按利特尔定律在途请求数 = 到达率 × 耗时，会涨 30 倍：没有上限的话，所有连接和内存都被这一个上游的请求占住，
 * 打到正常上游的请求也排不上。熔断器管的是"失败率高"，管不了"不失败、只是慢"，所以要舱壁。
 *
 * 三层：
 *   全局       整个实例同时处理的请求数
 *   每个 key   一个租户同时在途的请求数（一个租户发起大量长流式请求不影响别人）
 *   每个上游   打到这个上游的在途请求数：满了就换下一个候选上游（和熔断一样），全都满了才拒绝
 *
 * 每层都是信号量 + 有界等待：拿不到名额最多等 maxWait；已经有 maxQueue 个在等就直接拒绝，不让排队本身变成新的积压。
 * 名额在请求结束时释放（Controller 的 finally），客户端断开也一样：断开会让转发循环退出，走到 finally。
 */
@Component
public class Bulkhead {

    /** 被哪一层拒绝 */
    public enum Scope { GLOBAL, KEY, PROVIDER }

    /** 拿到的名额，用完必须 close（释放）；重复 close 无害 */
    public interface Permit extends AutoCloseable {
        @Override
        void close();
    }

    public static final Permit NONE = () -> { };

    private final BulkheadProperties config;
    private final MeterRegistry meters;
    private final Compartment global;
    private final Map<Long, Compartment> keys = new ConcurrentHashMap<>();
    private final Map<String, Compartment> providers = new ConcurrentHashMap<>();
    private final Timer waits;

    public Bulkhead(BulkheadProperties config, MeterRegistry meters) {
        this.config = config;
        this.meters = meters;
        this.global = new Compartment("global", "-", config.global(), true);
        this.waits = Timer.builder("gateway.bulkhead.wait").description("time spent waiting for a bulkhead permit")
                .register(meters);
    }

    /**
     * 请求进来时拿全局和这个 key 的名额（keyId 为 null：没有 key，只限全局）。
     * 返回 null 表示被拒绝，rejectedBy[0] 告诉调用方是哪一层。
     */
    public Permit enter(Long keyId, Scope[] rejectedBy) {
        if (!config.enabled()) {
            return NONE;
        }
        if (!global.acquire()) {
            rejectedBy[0] = Scope.GLOBAL;
            return null;
        }
        if (config.perKey() <= 0 || keyId == null) {
            return once(global::release);
        }
        // key 的舱壁按需创建，个数以 key 的总数为上限，每个只是一个信号量，不清理
        Compartment key = keys.computeIfAbsent(keyId,
                id -> new Compartment("key", "-", config.perKey(), false));
        if (!key.acquire()) {
            global.release();
            rejectedBy[0] = Scope.KEY;
            return null;
        }
        return once(() -> {
            key.release();
            global.release();
        });
    }

    /** 打这个上游之前拿名额。拿不到返回 null：调用方换下一个候选上游 */
    public Permit provider(String provider) {
        if (!config.enabled()) {
            return NONE;
        }
        Compartment compartment = providers.computeIfAbsent(provider,
                p -> new Compartment("provider", p, config.limitFor(p), true));
        return compartment.acquire() ? once(compartment::release) : null;
    }

    /** 测试和实验用：某个上游当前在途多少 */
    public int inFlight(String provider) {
        Compartment c = providers.get(provider);
        return c == null ? 0 : c.limit - c.semaphore.availablePermits();
    }

    /** 管理后台展示用：全局和每个上游的在途、上限、排队 */
    public record Compartments(boolean enabled, Usage global, Map<String, Usage> providers, int perKeyLimit) {
    }

    public record Usage(int active, int limit, int waiting) {
    }

    public Compartments snapshot() {
        Map<String, Usage> byProvider = new java.util.TreeMap<>();
        providers.forEach((name, c) -> byProvider.put(name, c.usage()));
        return new Compartments(config.enabled(), global.usage(), byProvider, config.perKey());
    }

    public int inFlightGlobal() {
        return global.limit - global.semaphore.availablePermits();
    }

    private static Permit once(Runnable release) {
        java.util.concurrent.atomic.AtomicBoolean closed = new java.util.concurrent.atomic.AtomicBoolean();
        return () -> {
            if (closed.compareAndSet(false, true)) {
                release.run();
            }
        };
    }

    private final class Compartment {
        final int limit;
        final Semaphore semaphore;
        final AtomicInteger waiting = new AtomicInteger();
        final Counter rejected;

        Compartment(String scope, String name, int limit, boolean gauges) {
            this.limit = limit;
            this.semaphore = new Semaphore(limit, true); // 公平：先来先拿，排队有序
            this.rejected = Counter.builder("gateway.bulkhead.rejected").tag("scope", scope).tag("name", name)
                    .register(meters);
            if (gauges) { // key 的舱壁可能很多，不按 key 打指标（标签基数），只计拒绝次数
                Gauge.builder("gateway.bulkhead.active", semaphore, s -> limit - s.availablePermits())
                        .tag("scope", scope).tag("name", name).register(meters);
                Gauge.builder("gateway.bulkhead.waiting", waiting, AtomicInteger::get)
                        .tag("scope", scope).tag("name", name).register(meters);
                Gauge.builder("gateway.bulkhead.limit", () -> limit).tag("scope", scope).tag("name", name)
                        .register(meters);
            }
        }

        boolean acquire() {
            if (semaphore.tryAcquire()) {
                return true;
            }
            if (config.maxWait().isZero()) {
                rejected.increment();
                return false;
            }
            if (waiting.incrementAndGet() > config.maxQueue()) { // 队列满了：直接拒绝，不再等
                waiting.decrementAndGet();
                rejected.increment();
                return false;
            }
            long started = System.nanoTime();
            try {
                boolean got = semaphore.tryAcquire(config.maxWait().toNanos(), TimeUnit.NANOSECONDS);
                if (!got) {
                    rejected.increment();
                }
                return got;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                rejected.increment();
                return false;
            } finally {
                waiting.decrementAndGet();
                waits.record(System.nanoTime() - started, TimeUnit.NANOSECONDS);
            }
        }

        void release() {
            semaphore.release();
        }

        Usage usage() {
            return new Usage(limit - semaphore.availablePermits(), limit, waiting.get());
        }
    }
}
