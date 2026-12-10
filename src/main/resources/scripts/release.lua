-- 退回一个过期的预扣：请求在截止时间前没有结算，当作它已经死了（比如网关进程被 kill -9）。
--
-- KEYS[1] 余额   KEYS[2] 预扣记录   KEYS[3] 在途预扣登记表
-- ARGV[1] 请求 ID
--
-- 预扣记录还在，说明 Redis 从没结算过这个请求：把预扣的钱加回余额。
-- 判断错了也没关系：如果请求其实只是很慢、之后还会结算，settle.lua 看到预扣记录已经没了，
-- 会走"没有预扣、直接扣实际费用"的分支，结果仍然正确。截止时间只影响透支窗口，不影响账对不对。
--
-- 返回退回的金额（没有可退的返回 0）

local reserved = redis.call('GET', KEYS[2])
redis.call('ZREM', KEYS[3], ARGV[1])
if not reserved then
    return 0
end
redis.call('DEL', KEYS[2])
if redis.call('EXISTS', KEYS[1]) == 1 then
    redis.call('INCRBY', KEYS[1], tonumber(reserved))
end
return tonumber(reserved)
