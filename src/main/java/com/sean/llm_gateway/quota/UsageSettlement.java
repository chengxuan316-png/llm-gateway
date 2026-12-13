package com.sean.llm_gateway.quota;

import java.time.Duration;
import java.util.function.Consumer;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import com.sean.llm_gateway.config.GatewayProperties;

/**
 * 一个请求结束时的计费：先记账，再结算。
 *
 * 状态和它们存在哪里：
 *
 *   RESERVED        准入时预扣    Redis：预扣记录 res:{id}（金额:余额版本），在途登记表 resv（截止时间）
 *   USAGE_RECORDED  用量记账      本地日志一行，redis_pending=true、awaitSettle=true（日志写不进去就直接写库）
 *   DURABLE         确认落盘      本地日志已 fsync（组提交）
 *   SETTLED         Redis 结算    Redis：账户 hash 里的"已结算"标记 s:{id}；本地日志再追加一行结算结果
 *   PERSISTED       写进数据库    usage_logs 一行（request_id 唯一）+ api_keys 余额扣减，同一个事务
 *   RECONCILED      两边对齐      usage_logs.redis_pending=false
 *
 * 顺序的关键是"先记账、确认落盘，再在 Redis 扣钱"：反过来的话，Redis 扣了钱之后进程死掉或者磁盘写不进去，
 * 数据库就永远少一笔账单。现在任意一步之间崩溃，结局只有两种，两边都一致：
 *   - 记录没落盘：Redis 也没结算，预扣到截止时间由 releaseExpired 退回。这个请求两边都不收钱
 *   - 记录落盘了：它带着 redis_pending=true 进数据库，Redis 结算过没有都不要紧——
 *     对账脚本看到"已结算"标记就跳过，没有就补上。同一个请求不管走哪条路，Redis 只扣一次
 *
 * 幂等的依据都是请求 ID：数据库按 request_id 唯一索引去重；Redis 的结算和对账共用 rec:{id} 标记。
 */
@Component
public class UsageSettlement {

    /** 故障注入用：在这几步之后模拟进程被强杀 */
    enum Stage { RECORDED, DURABLE, SETTLED, ACKNOWLEDGED }

    /** 等 fsync 最多这么久；超时就不等了（记录在页缓存里，进程崩溃不丢，只怕断电），计数告警 */
    static final Duration DURABLE_TIMEOUT = Duration.ofSeconds(1);

    private final UsageLogWriter writer;
    private final QuotaService quota;
    private final boolean syncBeforeSettle;
    /** 结算的截止时间：记账之后这么久还没在 Redis 执行，就不扣了（写库线程的宽限期的一半） */
    private final java.time.Duration settleWindow;

    volatile Consumer<Stage> crashpoint = stage -> {
    };

    /**
     * @param stored       记录存在了哪里
     * @param redisPending Redis 是否还欠着这次结算（降级放行、结算失败、或者记录没存住而没有结算）
     */
    public record Result(UsageLogWriter.Stored stored, boolean redisPending) {
    }

    @Autowired
    public UsageSettlement(UsageLogWriter writer, QuotaService quota, GatewayProperties properties) {
        this(writer, quota, properties.quota().usageSyncBeforeSettle(),
                properties.quota().usageSettleGrace().dividedBy(2));
        // 账单入库、不需要对账之后，Redis 里的"已结算"标记就没用了：删掉，不靠过期
        writer.onSettledInDatabase(quota::forgetSettlements);
    }

    UsageSettlement(UsageLogWriter writer, QuotaService quota, boolean syncBeforeSettle) {
        this(writer, quota, syncBeforeSettle, java.time.Duration.ofSeconds(30));
    }

    UsageSettlement(UsageLogWriter writer, QuotaService quota, boolean syncBeforeSettle,
                    java.time.Duration settleWindow) {
        this.writer = writer;
        this.quota = quota;
        this.syncBeforeSettle = syncBeforeSettle;
        this.settleWindow = settleWindow;
    }

    /**
     * @param usage     这个请求的用量和费用（redis_pending 由这里决定）
     * @param admission 准入结果；没走到准入（请求格式错误、被限流）时为 null，不用结算
     */
    public Result complete(UsageRecord usage, QuotaService.Allowed admission, int actualTokens, long actualCost) {
        if (admission == null) {
            return new Result(writer.record(usage.settled(false)).stored(), false);
        }
        boolean willSettle = !admission.degraded();
        UsageRecord record = usage.beforeSettle(willSettle);
        UsageLogWriter.Ticket ticket = writer.record(record);
        crashpoint.accept(Stage.RECORDED);
        if (!willSettle) {
            return new Result(ticket.stored(), true); // 降级放行：Redis 没预扣，等对账
        }
        boolean metered = admission.admission().metered();
        if (metered && syncBeforeSettle) {
            // 不计费的 key 没有钱要对，不用等 fsync
            ticket = writer.makeDurable(ticket, record);
            crashpoint.accept(Stage.DURABLE);
        }
        if (metered && ticket.stored() == UsageLogWriter.Stored.LOST) {
            // 账单哪里都没存住：不在 Redis 扣钱，预扣到期退回。少收一次钱，但不会出现"扣了钱却没有账单"
            return new Result(ticket.stored(), true);
        }
        if (metered && syncBeforeSettle && !ticket.durable() && writer.strict()) {
            // STRICT：没确认落盘就不扣钱。记录在页缓存里，多半能写进数据库，那时按待对账由对账扣上；
            // 万一断电丢了，预扣到期退回，两边都不收
            writer.settlementResult(ticket, record.requestId(), false, null);
            return new Result(ticket.stored(), true);
        }
        // 截止时间从记账时算起：写库线程等结算结果的宽限期也从这时算，截止时间是宽限期的一半，
        // 所以 Redis 真正执行结算时，写库线程一定还在等它的结果，不会已经按待对账写了库
        long deadline = record.createdAt().atZone(java.time.ZoneId.systemDefault()).toInstant().toEpochMilli()
                + settleWindow.toMillis();
        long result = quota.settle(admission, actualTokens, actualCost, deadline);
        crashpoint.accept(Stage.SETTLED);
        boolean settled = result >= 0 || result == QuotaService.UNMETERED;
        writer.settlementResult(ticket, record.requestId(), settled, result >= 0 ? result : null);
        crashpoint.accept(Stage.ACKNOWLEDGED);
        return new Result(ticket.stored(), !settled);
    }
}
