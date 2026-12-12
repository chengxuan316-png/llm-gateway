-- 从数据库加载余额到 Redis，同时把加载值已经包含的待对账请求标成"已对账"。
--
-- 数据库余额里已经扣了这些请求的费用；如果不标记，对账任务会在加载后的余额上再扣一次。
-- 只在余额不存在时写入（多个请求同时发现余额缺失，只有第一个生效）。
-- 同时把余额版本加一：在途请求的预扣扣在被丢弃的旧余额上，结算和退回时要能认出来（见 settle.lua）。
--
-- KEYS[1] 余额   KEYS[2] 余额版本   KEYS[3..n] 这些请求的已对账标记
-- ARGV[1] 数据库里的余额   ARGV[2] 标记保留多久（毫秒）

if redis.call('EXISTS', KEYS[1]) == 1 then
    return 0
end
redis.call('SET', KEYS[1], ARGV[1])
redis.call('INCR', KEYS[2])
for i = 3, #KEYS do
    redis.call('SET', KEYS[i], 1, 'PX', tonumber(ARGV[2]))
end
return 1
