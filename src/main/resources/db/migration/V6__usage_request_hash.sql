-- 请求内容的指纹（规范化后 SHA-256 的前 16 位）：用来量"完全相同的请求"占多少，
-- 决定值不值得做响应缓存。网关本身不按它缓存
ALTER TABLE usage_logs
    ADD COLUMN request_hash CHAR(16) NULL COMMENT '请求内容指纹，用于统计重复请求' AFTER client,
    ADD KEY idx_usage_logs_key_hash_time (key_id, request_hash, created_at);
