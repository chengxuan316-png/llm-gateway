-- 结算：请求结束后，用真实用量修正准入时的预估，把费用扣在 Redis 余额上。
--
-- 账户是一个 hash（KEYS[2]）：
--   b           余额
--   v           余额版本（由 MySQL 分配，见 load_balance.lua）
--   r:请求ID    这个请求在这份余额上的预扣
--   s:请求ID    这个请求的费用已经扣在这份余额上（"已结算"标记，和 reconcile.lua 共用）
--
-- 为什么标记放在余额的同一个 key 里：对账靠标记判断一笔费用扣过没有。标记要是单独一个 key，就可能单独丢掉
-- （过期、内存不够被淘汰），余额却还在，对账以为没扣过、再扣一次。放在同一个 key 里，标记丢了余额一定也丢了，
-- 下次准入会从 MySQL 带新版本重建，账单入库时版本落后、按待对账补扣，不会重复。
-- 同理，标记也不需要过期时间：余额重建时整个 hash 换掉，旧标记随之消失；账单入库或对账完成后显式删除。
--
-- KEYS[1] 准入时所在窗口的 TPM 计数   KEYS[2] 账户   KEYS[3] 在途预扣登记表
-- ARGV[1] token 修正量 = 实际 - 预占   ARGV[2] 实际费用   ARGV[3] 是否计费（1/0）   ARGV[4] 请求 ID
-- ARGV[5] 截止时间（毫秒，Unix 时间）：过了就不结算，交给对账
--
-- 返回：
--   >= 0  费用扣在了这个版本的余额上（或者之前已经扣过）。账单入库时记下这个版本
--   -1    账户不在 Redis 里（充值后被删掉、Redis 丢了数据）：没扣。账单按待对账入库，
--         下次重建时快照已经包含它，或者对账补上
--   -2    过了截止时间：没扣。写库线程等结算结果有个宽限期，过了就按待对账入库；
--         太晚的结算如果还扣钱，可能和对账、余额重建各扣一次
--   -3    不计费的 key：只修正了 TPM
--
-- TPM 计数只在还存在时修改：窗口可能已经过期，这时 INCRBY 会凭空造出一个没有过期时间的新 key。

if tonumber(ARGV[1]) ~= 0 and redis.call('EXISTS', KEYS[1]) == 1 then
    redis.call('INCRBY', KEYS[1], ARGV[1])
end
local requestId = ARGV[4]
if ARGV[3] ~= '1' then
    redis.call('ZREM', KEYS[3], requestId)
    return -3
end
local now = redis.call('TIME')
if tonumber(now[1]) * 1000 + math.floor(tonumber(now[2]) / 1000) > tonumber(ARGV[5]) then
    return -2
end
if redis.call('EXISTS', KEYS[2]) == 0 then
    redis.call('ZREM', KEYS[3], requestId)
    return -1
end
local version = tonumber(redis.call('HGET', KEYS[2], 'v') or '0')
if redis.call('HEXISTS', KEYS[2], 's:' .. requestId) == 1 then
    return version -- 对账已经补过（写库线程等不到结果、按待对账写了库）
end
local actual = tonumber(ARGV[2])
local reserved = redis.call('HGET', KEYS[2], 'r:' .. requestId)
if reserved then
    redis.call('HINCRBY', KEYS[2], 'b', tonumber(reserved) - actual)
    redis.call('HDEL', KEYS[2], 'r:' .. requestId)
elseif actual ~= 0 then
    redis.call('HINCRBY', KEYS[2], 'b', -actual)
end
redis.call('HSET', KEYS[2], 's:' .. requestId, 1)
redis.call('ZREM', KEYS[3], requestId)
return version
