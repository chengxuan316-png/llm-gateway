package com.sean.llm_gateway.quota;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import com.sean.llm_gateway.config.GatewayProperties;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;

/**
 * Redis 恢复后，把降级期间漏掉的结算补进 Redis 余额。
 *
 * 问题：Redis 短暂不可用时，准入降级放行、结算写不进去，但用量日志照常写数据库、照常扣数据库余额。
 * Redis 恢复后旧余额还在（数据没丢），就不会重新从数据库加载，于是 Redis 余额一直偏高，
 * 之后的准入按偏高的余额放行，可能透支。
 *
 * 做法：这类请求在用量日志里标成 redis_pending。这里定期取出来，逐条用 reconcile.lua 补进 Redis，
 * 补完清掉标记。每条按请求 ID 幂等（Redis 里留"已对账"标记），所以重复对账不会重复扣钱；
 * 只按单个请求调整余额，不拿数据库余额覆盖 Redis，所以还在进行中的请求的预扣不受影响。
 *
 * 同一个循环里还退回过期的预扣（{@link QuotaService#releaseExpired}）：进程被强杀时在途请求的预扣。
 *
 * Redis 熔断时不跑：本来就连不上，等它半开、恢复了再说。
 */
@Component
public class BalanceReconciler {

    private static final Logger log = LoggerFactory.getLogger(BalanceReconciler.class);
    private static final int BATCH = 500;

    private final UsageLogRepository usage;
    private final QuotaService quota;
    private final com.sean.llm_gateway.resilience.RedisGuard redisGuard;
    private final Duration interval;
    private final Counter reconciled;
    private final Counter releasedReservations;
    private volatile boolean running = true;
    private Thread worker;

    public BalanceReconciler(UsageLogRepository usage, QuotaService quota,
                             com.sean.llm_gateway.resilience.RedisGuard redisGuard,
                             GatewayProperties properties, MeterRegistry meters) {
        this.usage = usage;
        this.quota = quota;
        this.redisGuard = redisGuard;
        this.interval = properties.quota().reconcileInterval();
        this.reconciled = Counter.builder("gateway.quota.reconciled")
                .description("Requests whose cost was carried into Redis after an outage").register(meters);
        this.releasedReservations = Counter.builder("gateway.quota.reservations.released")
                .description("Reservations refunded because their request never settled").register(meters);
        Gauge.builder("gateway.quota.reconcile.pending", usage, UsageLogRepository::pendingCount).register(meters);
    }

    @PostConstruct
    void start() {
        worker = Thread.ofVirtual().name("balance-reconciler").start(() -> {
            while (running) {
                try {
                    Thread.sleep(interval);
                    if (!"OPEN".equals(redisGuard.state())) {
                        reconcileOnce();
                        QuotaService.Released released = quota.releaseExpired(System.currentTimeMillis());
                        releasedReservations.increment(released.reservations());
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                } catch (RuntimeException e) {
                    log.warn("balance reconciliation round failed, retrying later: {}", e.getMessage());
                }
            }
        });
    }

    /**
     * 对账一轮，直到没有待对账的记录。Redis 中途不可用就停下，没补完的留给下一轮。
     *
     * @return 这一轮真正补进 Redis 的请求数（之前补过、这次跳过的不算）
     */
    public int reconcileOnce() {
        int applied = 0;
        while (true) {
            List<UsageLogRepository.Pending> batch = usage.pending(BATCH);
            if (batch.isEmpty()) {
                return applied;
            }
            List<String> done = new ArrayList<>(batch.size());
            try {
                for (UsageLogRepository.Pending row : batch) {
                    if (quota.reconcile(row.keyId(), row.requestId(), row.costMicros())) {
                        applied++;
                    }
                    done.add(row.requestId());
                }
            } finally {
                // 补了几条就先清几条：Redis 的标记保证没清掉的下次重放也不会重复扣
                usage.clearPending(done);
                reconciled.increment(done.size());
            }
            if (batch.size() < BATCH) {
                return applied;
            }
        }
    }

    @PreDestroy
    void stop() throws InterruptedException {
        running = false;
        if (worker != null) {
            worker.interrupt();
            worker.join(Duration.ofSeconds(2));
        }
    }
}
