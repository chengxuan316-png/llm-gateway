-- 对账：把一条"待对账"账单的费用补进当前版本的 Redis 余额，同一个版本只补一次。
--
-- 待对账的账单有这几种：准入时 Redis 不可用（降级放行）；结算失败、超时、过了截止时间；
-- 结算时余额不在 Redis 里；以及结算之后、入库之前 Redis 余额被重建过（入库时版本落后）。
-- 数据库那边已经按实际费用扣过了；这里让当前版本的 Redis 余额也扣上：
--   有当前版本的预扣记录 -> 退补 预扣 - 实际
--   没有                 -> 扣掉实际费用
--
-- 幂等：补完留下"已结算"标记 v版本。同一个版本重复执行直接跳过；版本变了（余额重建过）说明旧版本的扣款
-- 随旧余额一起丢了，而这条账单入库晚于重建、不在重建用的快照里，所以要在新版本上再扣一次。
--
-- 不会用数据库余额覆盖 Redis：那会抹掉还在进行中的请求的预扣。
--
-- KEYS[1] 余额   KEYS[2] 预扣记录   KEYS[3] 已结算标记   KEYS[4] 在途预扣登记表   KEYS[5] 余额版本
-- ARGV[1] 实际费用   ARGV[2] 标记保留多久（毫秒）   ARGV[3] 请求 ID
-- 返回 1 这次补了；0 这个版本已经补过；2 余额不在 Redis 里（下次重建时快照已经包含这笔账单，不用补）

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

if redis.call("EXISTS", KEYS[1]) == 0 then
    redis.call("ZREM", KEYS[4], ARGV[3])
    return 2
end
local version = redis.call("GET", KEYS[5]) or "0"
if appliedOnCurrentBalance(redis.call("GET", KEYS[3]), version) then
    return 0
end
local actual = tonumber(ARGV[1])
local reserved = reservedOnCurrentBalance(redis.call("GET", KEYS[2]), version)
if reserved then
    redis.call("INCRBY", KEYS[1], reserved - actual)
elseif actual ~= 0 then
    redis.call("DECRBY", KEYS[1], actual)
end
redis.call("DEL", KEYS[2])
redis.call("ZREM", KEYS[4], ARGV[3])
redis.call("SET", KEYS[3], "v" .. version, "PX", tonumber(ARGV[2]))
return 1
