-- 退回一个超时没结算的预扣（请求多半随网关进程一起死了）。
--
-- 预扣在账户 hash 里（r:请求ID）。账户被删掉重建过，预扣就随旧余额一起没了，这里什么都不退：
-- 新余额从数据库快照重建，里面从没扣过它。
--
-- KEYS[1] 账户   KEYS[2] 在途预扣登记表   ARGV[1] 请求 ID
-- 返回退回了多少（0 表示没有可退的）

local requestId = ARGV[1]
redis.call('ZREM', KEYS[2], requestId)
local reserved = redis.call('HGET', KEYS[1], 'r:' .. requestId)
if not reserved then
    return 0
end
redis.call('HDEL', KEYS[1], 'r:' .. requestId)
redis.call('HINCRBY', KEYS[1], 'b', tonumber(reserved))
return tonumber(reserved)
