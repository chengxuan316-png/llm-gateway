-- Redis 余额的版本由 MySQL 分配：每次从数据库重建 Redis 余额，balance_version 加一（和读余额在同一个事务、同一把行锁里）。
-- 每条账单记下它的费用是在哪个版本的 Redis 余额上扣的（redis_version）。入库时如果这个版本比 key 当前的版本旧，
-- 说明 Redis 余额在它结算之后、入库之前被重建过，重建用的数据库快照里没有它，就标成待对账，由对账补进新余额。
--
-- 充值之后要删掉 Redis 里的旧余额（下次重新加载）。删的时候 Redis 不可用，对账任务要稍后重试，否则 Redis
-- 会一直用不含这笔充值的旧余额。每次充值 balance_reset_seq 加一，删成功后 balance_reset_done 追上它；
-- done < seq 就是还欠一次删除。用序号而不是布尔值：两次充值交错时，前一次删除成功不能抹掉后一次的待办
ALTER TABLE api_keys
    ADD COLUMN balance_version BIGINT NOT NULL DEFAULT 0 COMMENT 'Redis 余额从数据库重建的次数（版本号）',
    ADD COLUMN balance_reset_seq BIGINT NOT NULL DEFAULT 0 COMMENT '充值次数（每次都要删 Redis 旧余额）',
    ADD COLUMN balance_reset_done BIGINT NOT NULL DEFAULT 0 COMMENT '已经删成功的充值序号';

ALTER TABLE usage_logs
    ADD COLUMN redis_version BIGINT NULL COMMENT '费用扣在哪个版本的 Redis 余额上；NULL 表示还没扣（待对账）或不计费' AFTER redis_pending;

-- Redis 不可用时这个 key 怎么限流：FAIL_OPEN / LOCAL_FALLBACK / FAIL_CLOSED，NULL 用全局默认（gateway.degradation.mode）
ALTER TABLE api_keys
    ADD COLUMN degradation_mode VARCHAR(16) NULL COMMENT 'Redis 不可用时的限流策略，NULL 用全局默认';
