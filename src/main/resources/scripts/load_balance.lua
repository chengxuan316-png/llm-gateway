-- 从数据库重建 Redis 账户。由 QuotaService 在一个数据库事务里调用：事务锁住 api_keys 这一行、读出余额、
-- 把 balance_version 加一，再执行这个脚本，成功后才提交。持有行锁期间，这个 key 的账单写不进数据库
-- （写库也要锁这一行），所以快照和"之后才入库的账单"之间界限分明：之后入库的账单带着旧版本，入库时会被标成待对账。
--
-- 新账户是一个全新的 hash：旧余额上的预扣和已结算标记都不带过来，它们属于被丢弃的那份余额。
-- 快照里已经扣过、但还标着待对账的账单：数据库余额已经包含它们，在新账户上标成"已结算"，对账就不会再扣一次。
--
-- 只在账户不存在时写入（多个请求同时发现账户缺失，只有第一个生效；其余的事务回滚）。
-- 版本只往前走：KEYS[2] 记着 Redis 见过的最高版本（单独一个 key，账户被删掉它还在）。
-- 要写的版本不比它大（数据库回滚过一次重建，而 Redis 里那份账户已经删掉）就拒绝，让调用方从更大的版本重来。
--
-- KEYS[1] 账户   KEYS[2] 见过的最高版本
-- ARGV[1] 数据库里的余额   ARGV[2] 新版本   ARGV[3..n] 快照里待对账账单的请求 ID
-- 返回 1 写入了；0 账户已经存在；-1 版本倒退

if redis.call('EXISTS', KEYS[1]) == 1 then
    return 0
end
local current = tonumber(redis.call('GET', KEYS[2]) or '0')
if current >= tonumber(ARGV[2]) then
    return -1
end
redis.call('HSET', KEYS[1], 'b', ARGV[1], 'v', ARGV[2])
for i = 3, #ARGV do
    redis.call('HSET', KEYS[1], 's:' .. ARGV[i], 1)
end
redis.call('SET', KEYS[2], ARGV[2])
return 1
