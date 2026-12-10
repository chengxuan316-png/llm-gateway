-- Redis 余额对账：哪些请求的费用还没反映到 Redis 的余额上。
-- 降级放行（Redis 不可用时准入）或结算失败的请求，数据库照常扣了钱，但 Redis 的余额没动或没退补。
-- 这类请求标记为 redis_pending，Redis 恢复后由对账任务按请求 ID 幂等地补上，补完清掉标记。
ALTER TABLE usage_logs
    ADD COLUMN redis_pending BOOLEAN NOT NULL DEFAULT FALSE COMMENT 'Redis 余额还欠这个请求的结算',
    ADD COLUMN attempts      INT     NOT NULL DEFAULT 1     COMMENT '这个请求试了几个上游（失败切换）',
    ADD KEY idx_usage_logs_redis_pending (redis_pending, id);
