-- 退回一个过期的预扣：请求在截止时间前没有结算，当作它已经死了（比如网关进程被 kill -9）。
--
-- KEYS[1] 余额   KEYS[2] 预扣记录   KEYS[3] 在途预扣登记表   KEYS[4] 余额版本
-- ARGV[1] 请求 ID
--
-- 预扣记录还在，说明 Redis 从没结算过这个请求：把预扣的钱加回余额。
-- 判断错了也没关系：如果请求其实只是很慢、之后还会结算，settle.lua 看到预扣记录已经没了，
-- 会走"没有预扣、直接扣实际费用"的分支，结果仍然正确。截止时间只影响透支窗口，不影响账对不对。
--
-- 返回退回的金额（没有可退的返回 0）

-- 预扣记录的值是"金额:余额版本"。余额每次从数据库重新加载，版本加一（load_balance.lua）。
-- 版本对不上的预扣，扣在已经被丢弃的旧余额上：新余额是从数据库加载的，里面从没扣过它，
-- 所以既不能把它退回新余额，结算时也要按"没有预扣"处理。没有版本号的旧格式按当前版本算（升级前留下的）
local function reservedOnCurrentBalance(value, versionKey)
    if not value then
        return nil
    end
    local amount, version = string.match(value, '^(-?%d+):(%d+)$')
    if not amount then
        return tonumber(value)
    end
    if version ~= (redis.call('GET', versionKey) or '0') then
        return nil
    end
    return tonumber(amount)
end

local value = redis.call('GET', KEYS[2])
redis.call('ZREM', KEYS[3], ARGV[1])
if not value then
    return 0
end
redis.call('DEL', KEYS[2])
-- 扣在旧余额上的预扣：新余额里没扣过它，不退
local reserved = reservedOnCurrentBalance(value, KEYS[4])
if not reserved then
    return 0
end
if redis.call('EXISTS', KEYS[1]) == 1 then
    redis.call('INCRBY', KEYS[1], reserved)
end
return reserved
