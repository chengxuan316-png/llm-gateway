-- 对账：把一条"待对账"账单的费用补进当前的 Redis 余额，同一份余额只补一次。
--
-- 待对账的账单有这几种：准入时 Redis 不可用（降级放行）；结算失败、超时、过了截止时间；
-- 结算时账户不在 Redis 里；结算之后、入库之前余额被重建过（入库时版本落后）；
-- 以及结算成功、但进程在写下结算结果之前就死了。
-- 数据库那边已经按实际费用扣过了；这里让当前的 Redis 余额也扣上：
--   有这份余额上的预扣 -> 退补 预扣 - 实际
--   没有               -> 扣掉实际费用
--
-- 幂等：补完在账户 hash 里留下标记 s:请求ID，重复执行直接跳过。标记和余额在同一个 key 里（见 settle.lua）：
-- 只要余额还在，标记就在；余额被重建过，旧标记随旧余额一起消失，而这条账单入库晚于重建、不在快照里，
-- 所以在新余额上再扣一次正好。
--
-- 不会用数据库余额覆盖 Redis：那会抹掉还在进行中的请求的预扣。
--
-- KEYS[1] 账户   KEYS[2] 在途预扣登记表
-- ARGV[1] 实际费用   ARGV[2] 请求 ID
-- 返回 1 这次补了；0 已经补过；2 账户不在 Redis 里（下次重建时快照已经包含这笔账单，不用补）

local requestId = ARGV[2]
if redis.call('EXISTS', KEYS[1]) == 0 then
    redis.call('ZREM', KEYS[2], requestId)
    return 2
end
if redis.call('HEXISTS', KEYS[1], 's:' .. requestId) == 1 then
    return 0
end
local actual = tonumber(ARGV[1])
local reserved = redis.call('HGET', KEYS[1], 'r:' .. requestId)
if reserved then
    redis.call('HINCRBY', KEYS[1], 'b', tonumber(reserved) - actual)
    redis.call('HDEL', KEYS[1], 'r:' .. requestId)
elseif actual ~= 0 then
    redis.call('HINCRBY', KEYS[1], 'b', -actual)
end
redis.call('ZREM', KEYS[2], requestId)
redis.call('HSET', KEYS[1], 's:' .. requestId, 1)
return 1
