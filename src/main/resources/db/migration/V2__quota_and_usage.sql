-- P2：每个 key 的限流和余额，以及每个请求的用量日志
ALTER TABLE api_keys
    ADD COLUMN rpm_limit      INT    NULL COMMENT '每分钟最多请求数，NULL 表示不限',
    ADD COLUMN tpm_limit      INT    NULL COMMENT '每分钟最多 token 数，NULL 表示不限',
    ADD COLUMN balance_micros BIGINT NULL COMMENT '余额，单位是百万分之一美元；NULL 表示不计费';

-- 每个请求一行。只追加不修改，由后台线程批量写入
CREATE TABLE usage_logs (
    id                BIGINT      NOT NULL AUTO_INCREMENT PRIMARY KEY,
    request_id        CHAR(36)    NOT NULL,
    key_id            BIGINT      NOT NULL,
    model             VARCHAR(64) NOT NULL,
    provider          VARCHAR(64) NOT NULL,
    stream            BOOLEAN     NOT NULL,
    status            INT         NOT NULL,
    outcome           VARCHAR(32) NOT NULL,
    prompt_tokens     INT         NOT NULL,
    completion_tokens INT         NOT NULL,
    usage_estimated   BOOLEAN     NOT NULL COMMENT '上游没返回 usage（比如客户端中途断开），token 数是网关估算的',
    cost_micros       BIGINT      NOT NULL,
    ttft_ms           INT         NULL,
    latency_ms        INT         NOT NULL,
    created_at        DATETIME(3) NOT NULL,
    KEY idx_usage_logs_key_time (key_id, created_at)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4;
