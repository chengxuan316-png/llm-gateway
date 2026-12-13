-- 动态模型路由：通过管理接口增加、修改、下线模型，不用重启（见 ModelRouter、RouteRefresher）。
-- 同名的以这里为准，覆盖配置文件里的 gateway.models；disabled = TRUE 表示这个模型不对外提供（配置文件里有也一样）。
CREATE TABLE model_routes (
    model       VARCHAR(128) NOT NULL PRIMARY KEY COMMENT '对外的模型名',
    config      JSON         NULL COMMENT '路由配置（和 gateway.models.<name> 同样的结构）；下线时为 NULL',
    disabled    BOOLEAN      NOT NULL DEFAULT FALSE,
    version     BIGINT       NOT NULL COMMENT '最后一次修改时的路由表版本',
    updated_by  VARCHAR(64)  NULL,
    updated_at  TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3)
);

-- 每次修改留一条历史：谁、什么时候、改成了什么，可以按版本回滚
CREATE TABLE model_route_history (
    id          BIGINT       NOT NULL AUTO_INCREMENT PRIMARY KEY,
    model       VARCHAR(128) NOT NULL,
    version     BIGINT       NOT NULL,
    action      VARCHAR(16)  NOT NULL COMMENT 'PUT / DISABLE / DELETE / ROLLBACK',
    config      JSON         NULL,
    disabled    BOOLEAN      NOT NULL,
    updated_by  VARCHAR(64)  NULL,
    changed_at  TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    KEY idx_route_history_model (model, version)
);

-- 整张路由表的版本号：每次修改加一。各实例比较版本决定要不要重新加载（发布订阅通知丢了，定时轮询也能追上）
CREATE TABLE config_versions (
    name    VARCHAR(64) NOT NULL PRIMARY KEY,
    version BIGINT      NOT NULL
);
INSERT INTO config_versions (name, version) VALUES ('routes', 0);
