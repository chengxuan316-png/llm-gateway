-- 从数据库重建 Redis 余额。由 QuotaService 在一个数据库事务里调用：事务锁住 api_keys 这一行、读出余额、
-- 把 balance_version 加一，再执行这个脚本，成功后才提交。持有行锁期间，这个 key 的账单写不进数据库
-- （写库也要锁这一行），所以快照和"之后才入库的账单"之间界限分明：之后入库的账单带着旧版本，入库时会被标成待对账。
--
-- 快照里已经扣过、但还标着待对账的账单：数据库余额已经包含它们，标成"已扣在新版本上"，对账就不会再扣一次。
--
-- 只在余额不存在时写入（多个请求同时发现余额缺失，只有第一个生效；其余的事务回滚）。
-- 版本只往前走：Redis 里的版本比要写的还新（不应该发生，除非数据库回滚过）就拒绝，宁可再重建一次。
--
-- KEYS[1] 余额   KEYS[2] 余额版本   KEYS[3..n] 快照里待对账账单的已结算标记
-- ARGV[1] 数据库里的余额   ARGV[2] 新版本   ARGV[3] 标记保留多久（毫秒）
-- 返回 1 写入了；0 余额已经存在；-1 版本倒退

if redis.call('EXISTS', KEYS[1]) == 1 then
    return 0
end
local current = tonumber(redis.call('GET', KEYS[2]) or '0')
if current >= tonumber(ARGV[2]) then
    return -1
end
redis.call('SET', KEYS[1], ARGV[1])
redis.call('SET', KEYS[2], ARGV[2])
for i = 3, #KEYS do
    redis.call('SET', KEYS[i], 'v' .. ARGV[2], 'PX', tonumber(ARGV[3]))
end
return 1
