-- 对账：把一个"Redis 还欠着"的请求补进 Redis 余额，每个请求只补一次。
--
-- 这样的请求有两种：准入时 Redis 不可用（降级放行，Redis 没预扣），或结算时 Redis 不可用（预扣没退补）。
-- 数据库那边已经按实际费用扣过了；这里让 Redis 也只差这一笔实际费用：
--   有预扣记录 -> Redis 扣过预估，退补 预扣 - 实际
--   没有       -> Redis 什么都没扣，扣掉实际费用
-- 准入脚本其实执行了、只是回包超时被当成降级的请求，也有预扣记录，所以同样算对。
--
-- 幂等：补完留下"已对账"标记，重复执行直接跳过。标记和数据库里的 redis_pending 是两道保险：
-- Redis 补完、数据库清标记之前进程崩了，下次重放也不会再扣一次。
--
-- 不会用数据库余额覆盖 Redis：那会抹掉还在进行中的请求的预扣。
--
-- KEYS[1] 余额   KEYS[2] 预扣记录   KEYS[3] 已对账标记   KEYS[4] 在途预扣登记表   KEYS[5] 余额版本
-- ARGV[1] 实际费用   ARGV[2] 标记保留多久（毫秒）   ARGV[3] 请求 ID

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

if redis.call('EXISTS', KEYS[3]) == 1 then
    return 0
end
local actual = tonumber(ARGV[1])
local reserved = reservedOnCurrentBalance(redis.call('GET', KEYS[2]), KEYS[5])
if redis.call('EXISTS', KEYS[1]) == 1 then
    if reserved then
        redis.call('INCRBY', KEYS[1], reserved - actual)
    elseif actual ~= 0 then
        redis.call('DECRBY', KEYS[1], actual)
    end
end
-- 余额不在 Redis 里：下次准入会从数据库加载，而数据库已经包含这笔费用，什么都不用补
redis.call('DEL', KEYS[2])
redis.call('ZREM', KEYS[4], ARGV[3])
redis.call('SET', KEYS[3], 1, 'PX', tonumber(ARGV[2]))
return 1
