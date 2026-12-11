-- 调用方自报的来源（请求头 X-Gateway-Client，比如 travel-web / travel-eval）。
-- 同一个 key 被几处共用时，被限流了才分得清额度是谁用掉的
ALTER TABLE usage_logs
    ADD COLUMN client VARCHAR(32) NULL COMMENT '调用方自报的来源（X-Gateway-Client）' AFTER key_id;
