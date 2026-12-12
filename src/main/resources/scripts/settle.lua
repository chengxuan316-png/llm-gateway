-- 结算：请求结束后，用真实用量修正准入时的预估，把费用扣在 Redis 余额上。
--
-- KEYS[1] 准入时所在窗口的 TPM 计数   KEYS[2] 余额   KEYS[3] 这个请求的预扣记录
-- KEYS[4] 这个请求的"已结算"标记（和 reconcile.lua 共用）   KEYS[5] 在途预扣登记表   KEYS[6] 余额版本
-- ARGV[1] token 修正量 = 实际 - 预占   ARGV[2] 实际费用   ARGV[3] 是否计费（1/0）
-- ARGV[4] 标记保留多久（毫秒，兜底；正常由入库和对账之后显式删除）   ARGV[5] 请求 ID
-- ARGV[6] 截止时间（毫秒，Unix 时间）：过了就不结算，交给对账
--
-- 返回：
--   >= 0  费用扣在了这个版本的余额上（或者之前已经扣过）。账单入库时记下这个版本
--   -1    余额不在 Redis 里（充值后被删掉、Redis 丢了数据）：没扣。账单按待对账入库，
--         下次重建余额时快照已经包含它，或者对账补上
--   -2    过了截止时间：没扣。写库线程等结算结果有个宽限期，过了就按待对账入库；
--         太晚的结算如果还扣钱，可能和对账、余额重建各扣一次
--   -3    不计费的 key：只修正了 TPM
--
-- 只在 key 还存在时修改：TPM 窗口可能已经过期，余额可能刚被删掉等待重建，
-- 这时候 INCRBY 会凭空造出一个没有过期时间的新 key，反而是错的。

-- 预扣记录的值是"金额:余额版本"。余额每次从数据库重建，版本由 MySQL 分配、单调递增（load_balance.lua）。
-- 版本对不上的预扣，扣在已经被丢弃的旧余额上：新余额从数据库快照重建，里面从没扣过它，
-- 所以既不能把它退回新余额，结算时也要按"没有预扣"处理。没有版本号的旧格式按当前版本算（升级前留下的）
local function reservedOnCurrentBalance(value, version)
    if not value then
        return nil
    end
    local amount, reservedOn = string.match(value, "^(-?%d+):(%d+)$")
    if not amount then
        return tonumber(value)
    end
    if reservedOn ~= version then
        return nil
    end
    return tonumber(amount)
end

-- "已结算"标记记的是费用扣在哪个版本的余额上（"v版本"）。旧格式的 "1" 是升级前留下的，当作已经扣在当前余额上
local function appliedOnCurrentBalance(marker, version)
    return marker == "1" or marker == ("v" .. version)
end

if tonumber(ARGV[1]) ~= 0 and redis.call("EXISTS", KEYS[1]) == 1 then
    redis.call("INCRBY", KEYS[1], ARGV[1])
end
if ARGV[3] ~= "1" then
    redis.call("ZREM", KEYS[5], ARGV[5])
    return -3
end
local now = redis.call("TIME")
if tonumber(now[1]) * 1000 + math.floor(tonumber(now[2]) / 1000) > tonumber(ARGV[6]) then
    return -2
end
if redis.call("EXISTS", KEYS[2]) == 0 then
    return -1
end
local version = redis.call("GET", KEYS[6]) or "0"
if appliedOnCurrentBalance(redis.call("GET", KEYS[4]), version) then
    return tonumber(version) -- 对账已经补过（写库线程等不到结果、按待对账写了库）
end
local actual = tonumber(ARGV[2])
local reserved = reservedOnCurrentBalance(redis.call("GET", KEYS[3]), version)
if reserved then
    redis.call("INCRBY", KEYS[2], reserved - actual)
elseif actual ~= 0 then
    redis.call("DECRBY", KEYS[2], actual)
end
redis.call("DEL", KEYS[3])
redis.call("ZREM", KEYS[5], ARGV[5])
redis.call("SET", KEYS[4], "v" .. version, "PX", ARGV[4])
return tonumber(version)
