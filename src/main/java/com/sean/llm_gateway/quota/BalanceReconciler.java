package com.sean.llm_gateway.quota;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

import com.sean.llm_gateway.config.GatewayProperties;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;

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
 *
 * 跟着容器的生命周期起停（SmartLifecycle），而不是 @PostConstruct 起一个线程就不管：
 * Redis 连接工厂停了（关机，或者测试里 Spring 暂停暂时不用的上下文），这个循环也得停，
 * 否则每一轮都会撞上"连接工厂已停止"，失败记进 Redis 熔断器，恢复后第一个请求就可能把熔断器打开。
 * 阶段取默认的最大值：比 Redis 连接工厂晚启动、早停止。
 */
@Component
public class BalanceReconciler implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(BalanceReconciler.class);
    private static final int BATCH = 500;

    private final UsageLogRepository usage;
    private final QuotaService quota;
    private final com.sean.llm_gateway.resilience.RedisGuard redisGuard;
    private final Duration interval;
    private final Counter reconciled;
    private final Counter applied;
    private final Counter skipped;
    private final Counter releasedReservations;
    private volatile boolean running;
    private Thread worker;

    public BalanceReconciler(UsageLogRepository usage, QuotaService quota,
                             com.sean.llm_gateway.resilience.RedisGuard redisGuard,
                             GatewayProperties properties, MeterRegistry meters) {
        this.usage = usage;
        this.quota = quota;
        this.redisGuard = redisGuard;
        this.interval = properties.quota().reconcileInterval();
        this.reconciled = Counter.builder("gateway.quota.reconciled")
                .description("Pending requests this instance processed").register(meters);
        // 多个实例的对账任务会同时扫到同一批待对账的行：真正补进 Redis 的记 applied，
        // 发现已经补过（别的实例或结算本身做过）而跳过的记 skipped。两者之和 = reconciled
        this.applied = Counter.builder("gateway.quota.reconcile.applied")
                .description("Pending requests whose cost this instance carried into Redis").register(meters);
        this.skipped = Counter.builder("gateway.quota.reconcile.skipped")
                .description("Pending requests already applied to Redis elsewhere, skipped").register(meters);
        this.releasedReservations = Counter.builder("gateway.quota.reservations.released")
                .description("Reservations refunded because their request never settled").register(meters);
        Gauge.builder("gateway.quota.reconcile.pending", usage, UsageLogRepository::pendingCount).register(meters);
    }

    @Override
    public synchronized void start() {
        if (running) {
            return;
        }
        running = true;
        worker = Thread.ofVirtual().name("balance-reconciler").start(() -> {
            while (running) {
                try {
                    Thread.sleep(interval);
                    if (!"OPEN".equals(redisGuard.state())) {
                        reconcileOnce();
                        retryBalanceResets();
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
    /** 充值后没删掉的 Redis 旧余额（当时 Redis 不可用）：重试 */
    public void retryBalanceResets() {
        usage.pendingBalanceResets(100).forEach((keyId, seq) -> {
            if (quota.resetBalance(keyId)) {
                usage.balanceResetDone(keyId, seq);
            }
        });
    }

    public int reconcileOnce() {
        int appliedNow = 0;
        while (true) {
            java.util.Map<Long, List<String>> processed = new java.util.HashMap<>();
            int[] counts = usage.claimPending(BATCH, batch -> {
                List<String> done = new ArrayList<>(batch.size());
                int appliedInBatch = 0;
                for (UsageLogRepository.Pending row : batch) {
                    if (quota.reconcile(row.keyId(), row.requestId(), row.costMicros())) {
                        appliedInBatch++;
                    }
                    done.add(row.requestId());
                    processed.computeIfAbsent(row.keyId(), k -> new ArrayList<>()).add(row.requestId());
                }
                return new UsageLogRepository.ClaimResult<>(done, new int[] {batch.size(), appliedInBatch});
            });
            // 待对账标记已经清掉（事务提交了）：Redis 里的"已结算"标记没用了
            quota.forgetSettlements(processed);
            int handled = counts[0];
            reconciled.increment(handled);
            applied.increment(counts[1]);
            skipped.increment(handled - counts[1]);
            appliedNow += counts[1];
            if (handled < BATCH) {
                return appliedNow;
            }
        }
    }

    @Override
    public synchronized void stop() {
        running = false;
        if (worker != null) {
            worker.interrupt();
            try {
                worker.join(Duration.ofSeconds(2));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            worker = null;
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }
}
