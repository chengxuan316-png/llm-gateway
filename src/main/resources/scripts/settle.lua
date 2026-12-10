-- 结算：请求结束后，用真实用量修正准入时的预估。
--
-- KEYS[1] 准入时所在窗口的 TPM 计数   KEYS[2] 余额   KEYS[3] 这个请求的预扣记录
-- KEYS[4] 这个请求"已经记进 Redis 余额"的标记（和 reconcile.lua 共用）
-- ARGV[1] token 修正量 = 实际 - 预占（通常是负数，也就是退回多占的）
-- KEYS[5] 在途预扣登记表
-- ARGV[2] 实际费用   ARGV[3] 是否计费（1/0）   ARGV[4] 标记保留多久（毫秒）   ARGV[5] 请求 ID
--
-- 结算完留下标记：脚本在 Redis 里执行成功、但网关这边超时以为失败时，这个请求会被标成待对账，
-- 对账看到标记就跳过，不会再扣一次。
--
-- 余额：有预扣记录就退补"预扣 - 实际"，并删掉记录；
-- 没有预扣记录（Redis 丢过数据、余额是从数据库重新加载的，加载值里没有这个请求），就直接扣实际费用。
-- 只在 key 还存在时修改：TPM 窗口可能已经过期，余额可能刚被充值操作删掉等待重建，
-- 这时候 INCRBY 会凭空造出一个没有过期时间的新 key，反而是错的。

if tonumber(ARGV[1]) ~= 0 and redis.call('EXISTS', KEYS[1]) == 1 then
    redis.call('INCRBY', KEYS[1], ARGV[1])
end
if ARGV[3] == '1' and redis.call('EXISTS', KEYS[4]) == 0 then
    local actual = tonumber(ARGV[2])
    local reserved = redis.call('GET', KEYS[3])
    if redis.call('EXISTS', KEYS[2]) == 1 then
        if reserved then
            redis.call('INCRBY', KEYS[2], tonumber(reserved) - actual)
        elseif actual ~= 0 then
            redis.call('DECRBY', KEYS[2], actual)
        end
    end
    redis.call('DEL', KEYS[3])
    redis.call('SET', KEYS[4], '1', 'PX', ARGV[4])
end
redis.call('ZREM', KEYS[5], ARGV[5])
return 0
