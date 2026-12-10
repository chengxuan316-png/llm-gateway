-- 用量日志的幂等：同一个请求最多记一次账。
-- 写库失败后会重试、落盘补写，同一批可能被写两次（比如事务其实已经提交了，只是确认回包时网络断了）。
-- 写入前先查已存在的 request_id 并跳过；这个唯一索引是最后一道防线，保证就算判断漏了也不会重复扣钱。
ALTER TABLE usage_logs
    ADD UNIQUE KEY uk_usage_logs_request_id (request_id);
