-- 网关发给调用方的虚拟 key。只存 SHA-256 哈希，不存明文：数据库泄露了也拿不到可用的 key
CREATE TABLE api_keys (
    id          BIGINT       NOT NULL AUTO_INCREMENT PRIMARY KEY,
    name        VARCHAR(100) NOT NULL COMMENT '用途说明，比如 "客服机器人"',
    key_hash    CHAR(64)     NOT NULL COMMENT 'SHA-256(明文 key) 的十六进制',
    key_prefix  VARCHAR(16)  NOT NULL COMMENT '明文前几位，只用于界面展示和排查',
    status      VARCHAR(16)  NOT NULL DEFAULT 'ACTIVE' COMMENT 'ACTIVE / DISABLED',
    created_at  DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    expires_at  DATETIME(3)  NULL COMMENT '为空表示永不过期',
    UNIQUE KEY uk_api_keys_key_hash (key_hash)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4;
