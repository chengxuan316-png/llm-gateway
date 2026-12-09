-- 结算：请求结束后，用真实用量修正准入时的预估。
--
-- KEYS[1] 准入时所在窗口的 TPM 计数   KEYS[2] 余额
-- ARGV[1] token 修正量 = 实际 - 预占（通常是负数，也就是退回多占的）
-- ARGV[2] 余额修正量 = 预扣 - 实际（正数是退款，负数是补扣）
--
-- 只在 key 还存在时修改：TPM 窗口可能已经过期，余额可能刚被充值操作删掉等待重建，
-- 这时候 INCRBY 会凭空造出一个没有过期时间的新 key，反而是错的。

if tonumber(ARGV[1]) ~= 0 and redis.call('EXISTS', KEYS[1]) == 1 then
    redis.call('INCRBY', KEYS[1], ARGV[1])
end
if tonumber(ARGV[2]) ~= 0 and redis.call('EXISTS', KEYS[2]) == 1 then
    redis.call('INCRBY', KEYS[2], ARGV[2])
end
return 0
