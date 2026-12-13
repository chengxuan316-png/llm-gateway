-- 准入检查：RPM、TPM、余额三项一起检查，全部通过才一起扣减。
-- 放在一个 Lua 脚本里有两个原因：
--   1. 原子性：Redis 单线程执行脚本，"检查 + 扣减"之间不会插进别的请求，多个网关实例并发也不会超卖
--   2. 一次网络往返：三项检查如果分开调用要 3 次以上往返
-- 而且不会出现"RPM 已经加了 1，结果余额不够被拒"这种扣了一半的情况。
--
-- 限流算法：滑动窗口计数器。只保存当前窗口和上一个窗口的计数，
-- 估算"过去 60 秒"的用量 = 上一窗口计数 × 它还剩在滑动窗口里的比例 + 当前窗口计数。
-- 比固定窗口平滑（不会在窗口交界处放进两倍流量），又比记录每个请求时间戳的滑动日志省内存。
--
-- KEYS[1] 当前窗口 RPM 计数   KEYS[2] 上一窗口 RPM 计数
-- KEYS[3] 当前窗口 TPM 计数   KEYS[4] 上一窗口 TPM 计数
-- KEYS[5] 账户（hash：b 余额，v 版本，r:请求ID 预扣，s:请求ID 已结算标记，见 settle.lua）
-- KEYS[6] 这个 key 的在途预扣登记表（有序集合：请求 ID -> 截止时间）
-- ARGV[1] 当前时间（毫秒）     ARGV[2] 窗口长度（毫秒）
-- ARGV[3] RPM 上限（-1 不限）  ARGV[4] TPM 上限（-1 不限）
-- ARGV[5] 本次预占的 token 数  ARGV[6] 本次预扣的费用   ARGV[7] 是否检查余额（1/0）
-- ARGV[8] 不再使用（以前是预扣记录的过期时间）
-- ARGV[9] 预扣的截止时间（毫秒，超过就当作请求已经死掉）   ARGV[10] 请求 ID
--
-- 预扣记在账户 hash 里（字段 r:请求ID），和余额同在一个 key：余额被删掉重建时预扣跟着一起没了，
-- 结算看不到预扣，就不会把它退到一份从没扣过它的新余额上。
--
-- 预扣记录：扣余额的同时，记下"这个请求预扣了多少"。结算和对账都看它：
-- 有它，说明 Redis 的余额里已经扣过这个请求的预估费用，结算时退补差额；
-- 没有，说明 Redis 从没扣过（准入时 Redis 不可用而降级放行），对账时要扣掉全部实际费用。
-- 同时在登记表里记下截止时间：网关进程被强杀时，在途请求永远不会结算，
-- 后台按登记表把过期的预扣退回去（release.lua），否则余额会永久偏低。
--
-- 返回 {结果, 已用量, 建议多少毫秒后重试}
--   结果：0 通过；1 超 RPM；2 超 TPM；3 Redis 里还没有余额（要先从数据库加载）；4 余额不足
--   重试时间：假设这期间这个 key 没有别的请求，最早哪一刻再发这个请求能通过；-1 表示永远不能
--   （这一个请求本身就超过上限，比如要的 token 比 TPM 上限还多）

local now = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local rpmLimit = tonumber(ARGV[3])
local tpmLimit = tonumber(ARGV[4])
local tokens = tonumber(ARGV[5])
local cost = tonumber(ARGV[6])
local checkBalance = ARGV[7] == '1'

local elapsed = now % window
local left = window - elapsed
-- 上一个窗口还有多少比例落在"过去一个窗口长度"之内
local prevWeight = left / window

local function counts(currentKey, previousKey)
    return tonumber(redis.call('GET', currentKey) or '0'), tonumber(redis.call('GET', previousKey) or '0')
end

-- 最早多少毫秒后，需要 need 的这个请求能通过（假设期间没有别的请求）。
-- 不能简单地等到当前窗口结束：窗口一换，当前窗口的计数整个变成"上一窗口"，几乎原样计入，照样会被拒。
local function waitMs(current, previous, need, limit)
    if need > limit then
        return -1
    end
    if current + need <= limit then
        -- 当前窗口里就能等到：上一窗口的权重衰减到 previous × (left − t) / window ≤ limit − current − need
        local t = left - (limit - current - need) * window / previous
        return math.max(0, math.ceil(t))
    end
    -- 当前窗口自己就满了：等它结束，它变成上一窗口、从全额开始衰减，
    -- 到 current × (window − t') / window + need ≤ limit 为止
    local t2 = window - (limit - need) * window / current
    return left + math.max(0, math.ceil(t2))
end

local rpmCurrent, rpmPrevious = counts(KEYS[1], KEYS[2])
local rpmUsed = rpmPrevious * prevWeight + rpmCurrent
local rpmOver = rpmLimit >= 0 and rpmUsed + 1 > rpmLimit

local tpmCurrent, tpmPrevious = counts(KEYS[3], KEYS[4])
local tpmUsed = tpmPrevious * prevWeight + tpmCurrent
local tpmOver = tpmLimit >= 0 and tpmUsed + tokens > tpmLimit

-- 两项都要算：只算先超的那项，倒计时结束后另一项可能还没恢复，客户端会再被拒一次、拿到另一个倒计时。
-- 没有新请求时每一项都只会越来越松，所以两个"最早能过"的时刻取较晚的那个，就是两项同时满足的最早时刻；
-- 有一项永远过不了（-1），整体就永远过不了。报告的原因是更晚恢复的那一项
if rpmOver or tpmOver then
    local rpmWait = rpmOver and waitMs(rpmCurrent, rpmPrevious, 1, rpmLimit) or 0
    local tpmWait = tpmOver and waitMs(tpmCurrent, tpmPrevious, tokens, tpmLimit) or 0
    if tpmWait < 0 then
        return {2, math.floor(tpmUsed), -1}
    end
    if rpmWait < 0 then
        return {1, math.floor(rpmUsed), -1}
    end
    if tpmWait > rpmWait then
        return {2, math.floor(tpmUsed), tpmWait}
    end
    return {1, math.floor(rpmUsed), rpmWait}
end

if checkBalance then
    local balance = redis.call('HGET', KEYS[5], 'b')
    if not balance then
        return {3, 0, 0}
    end
    if tonumber(balance) < cost then
        return {4, tonumber(balance), 0}
    end
    redis.call('HINCRBY', KEYS[5], 'b', -cost)
    redis.call('HSET', KEYS[5], 'r:' .. ARGV[10], cost)
    redis.call('ZADD', KEYS[6], tonumber(ARGV[9]), ARGV[10])
end

-- 计数器保留两个窗口长度：下一个窗口还要把它当"上一窗口"来读
redis.call('INCR', KEYS[1])
redis.call('PEXPIRE', KEYS[1], window * 2)
redis.call('INCRBY', KEYS[3], tokens)
redis.call('PEXPIRE', KEYS[3], window * 2)
return {0, math.floor(rpmUsed) + 1, 0}
