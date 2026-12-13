package com.sean.llm_gateway.quota;

import java.time.Duration;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import com.sean.llm_gateway.config.GatewayProperties;
import com.sean.llm_gateway.resilience.RedisGuard;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;

/**
 * 集群里现在有几个网关实例。Redis 不可用时，每个实例只能按本地计数限流，整个集群的放行量 = 每个实例的额度 × 实例数，
 * 所以本地额度要按实例数分（见 {@link DegradedLimiter}）。实例数不能写死：扩容、缩容、实例挂掉都会变。
 *
 * 做法：每个实例每 5 秒在 Redis 的有序集合里登记一次心跳（成员是实例 ID，分数是时间），15 秒内有心跳的算存活。
 * 每次读到的数缓存在本地：Redis 一旦不可用就读不到了，降级期间用的就是故障前看到的实例数。
 * 取最近 30 秒里见过的最大值，而不是最后一次：Redis 丢了数据（重启没持久化）之后，各实例要几秒才重新登记，
 * 这期间读到的数偏小，按偏小的数分本地额度就会超额。宁可多算几个实例（更保守），缩容要 30 秒后才体现。
 * 一个实例从启动起就没连上过 Redis（不知道有几个实例）时，按配置的 assumedInstances 算。
 *
 * 已知局限：故障期间扩容的新实例，看到的是配置值而不是真实实例数；故障期间缩容，剩下的实例仍按旧的（更多的）实例数分，
 * 只会更保守，不会超额。
 */
@Component
public class ClusterMembership implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(ClusterMembership.class);
    static final String KEY = "gw:instances";
    private static final Duration HEARTBEAT = Duration.ofSeconds(5);
    private static final Duration ALIVE = Duration.ofSeconds(15);

    private final StringRedisTemplate redis;
    private final RedisGuard redisGuard;
    private final int assumedInstances;
    private final String instanceId = UUID.randomUUID().toString();
    private volatile int lastKnown;
    /** 最近几次读到的实例数（每 5 秒一次，留 30 秒） */
    private final java.util.ArrayDeque<Integer> recent = new java.util.ArrayDeque<>();
    private volatile boolean running;
    private Thread worker;

    public ClusterMembership(StringRedisTemplate redis, RedisGuard redisGuard, GatewayProperties properties,
                             MeterRegistry meters) {
        this.redis = redis;
        this.redisGuard = redisGuard;
        this.assumedInstances = Math.max(1, properties.degradation().assumedInstances());
        Gauge.builder("gateway.cluster.instances", this, ClusterMembership::instances)
                .description("Gateway instances seen alive (last known value while Redis is unavailable)")
                .register(meters);
    }

    /** 当前（或故障前最后一次看到的）存活实例数，至少 1 */
    /** 每次心跳的结果（true 成功）：降级限流用它判断 Redis 是否连续健康，不必等到有请求 */
    private volatile java.util.function.Consumer<Boolean> heartbeatListener = ok -> { };

    public void onHeartbeat(java.util.function.Consumer<Boolean> listener) {
        this.heartbeatListener = listener;
    }

    public int instances() {
        return lastKnown > 0 ? lastKnown : assumedInstances;
    }

    /** 测试用 */
    void setLastKnownForTest(int instances) {
        lastKnown = instances;
    }

    void heartbeat() {
        long now = System.currentTimeMillis();
        try {
            Long alive = redisGuard.call(() -> {
                redis.opsForZSet().add(KEY, instanceId, now);
                redis.opsForZSet().removeRangeByScore(KEY, 0, now - ALIVE.toMillis() * 4);
                return redis.opsForZSet().count(KEY, now - ALIVE.toMillis(), Double.POSITIVE_INFINITY);
            });
            if (alive != null && alive > 0) {
                synchronized (recent) {
                    recent.addLast(alive.intValue());
                    while (recent.size() > (int) (Duration.ofSeconds(30).toMillis() / HEARTBEAT.toMillis())) {
                        recent.removeFirst();
                    }
                    lastKnown = recent.stream().mapToInt(Integer::intValue).max().orElse(alive.intValue());
                }
            }
            heartbeatListener.accept(true);
        } catch (RuntimeException e) {
            heartbeatListener.accept(false);
            log.debug("cluster heartbeat failed, keeping the last known instance count {}: {}", instances(),
                    e.getMessage());
        }
    }

    @Override
    public synchronized void start() {
        if (running) {
            return;
        }
        running = true;
        heartbeat();
        worker = Thread.ofVirtual().name("cluster-heartbeat").start(() -> {
            while (running) {
                try {
                    Thread.sleep(HEARTBEAT);
                    heartbeat();
                } catch (InterruptedException e) {
                    return;
                }
            }
        });
    }

    @Override
    public synchronized void stop() {
        running = false;
        if (worker != null) {
            worker.interrupt();
            worker = null;
        }
        try {
            redisGuard.run(() -> redis.opsForZSet().remove(KEY, instanceId)); // 正常下线：马上让别人知道
        } catch (RuntimeException ignored) {
            // 连不上就等它 15 秒后自然过期
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }
}
