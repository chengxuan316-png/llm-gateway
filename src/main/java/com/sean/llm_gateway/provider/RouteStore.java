package com.sean.llm_gateway.provider;

import java.sql.Timestamp;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import com.sean.llm_gateway.config.GatewayProperties;

import tools.jackson.databind.json.JsonMapper;

/**
 * 数据库里的动态路由（model_routes）、修改历史和整张路由表的版本号。
 *
 * 每次修改在一个事务里：版本号加一（config_versions 那一行的行锁让并发的修改排队，版本号严格递增）、写路由、写历史。
 * 读取也在一个只读事务里（MySQL 默认可重复读）：版本号和路由来自同一个快照，不会拿到"新路由配旧版本号"。
 */
@Component
public class RouteStore {

    private static final org.slf4j.Logger log = org.slf4j.LoggerFactory.getLogger(RouteStore.class);

    /** 某个时刻读出的全部动态路由 */
    public record Loaded(Map<String, GatewayProperties.ModelRoute> overrides, Set<String> disabled, long version) {
    }

    public record History(long version, String action, String config, boolean disabled, String updatedBy,
                          Timestamp changedAt) {
    }

    private final JdbcTemplate jdbc;
    private final JsonMapper json;
    private final TransactionTemplate write;
    private final TransactionTemplate read;

    public RouteStore(JdbcTemplate jdbc, JsonMapper json, PlatformTransactionManager transactions) {
        this.jdbc = jdbc;
        this.json = json;
        this.write = new TransactionTemplate(transactions);
        this.read = new TransactionTemplate(transactions);
        this.read.setReadOnly(true);
        this.read.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
    }

    public long version() {
        Long version = jdbc.queryForObject("SELECT version FROM config_versions WHERE name = 'routes'", Long.class);
        return version == null ? 0 : version;
    }

    public Loaded load() {
        return read.execute(status -> {
            long version = version();
            Map<String, GatewayProperties.ModelRoute> overrides = new HashMap<>();
            Set<String> disabled = new HashSet<>();
            jdbc.query("SELECT model, config, disabled FROM model_routes", rs -> {
                if (rs.getBoolean("disabled")) {
                    disabled.add(rs.getString("model"));
                } else {
                    try {
                        overrides.put(rs.getString("model"), parse(rs.getString("config")));
                    } catch (RuntimeException e) { // 一条存坏了的路由不能让整张表加载失败
                        log.error("ignoring unreadable route for '{}': {}", rs.getString("model"), e.getMessage());
                    }
                }
            });
            return new Loaded(overrides, disabled, version);
        });
    }

    /** 新增或修改一个模型的路由，返回新的路由表版本 */
    public long put(String model, GatewayProperties.ModelRoute route, String user) {
        return change(model, "PUT", json.writeValueAsString(route), false, user);
    }

    /** 下线：配置文件里有也不再对外提供 */
    public long disable(String model, String user) {
        return change(model, "DISABLE", null, true, user);
    }

    /** 删掉数据库里的这条：配置文件里有就回到配置文件的版本，没有就不再提供 */
    public long delete(String model, String user) {
        return write.execute(status -> {
            long version = bump();
            jdbc.update("DELETE FROM model_routes WHERE model = ?", model);
            history(model, version, "DELETE", null, false, user);
            return version;
        });
    }

    /** 回滚到这个模型在某个版本时的样子（那次修改之后的状态） */
    public long rollback(String model, long toVersion, String user) {
        return write.execute(status -> {
            List<History> rows = jdbc.query("""
                    SELECT version, action, config, disabled, updated_by, changed_at FROM model_route_history
                    WHERE model = ? AND version = ?""", this::mapHistory, model, toVersion);
            if (rows.isEmpty()) {
                throw new IllegalArgumentException("No change to '" + model + "' at version " + toVersion);
            }
            History target = rows.get(0);
            long version = bump();
            if (target.action().equals("DELETE")) {
                jdbc.update("DELETE FROM model_routes WHERE model = ?", model);
            } else {
                upsert(model, target.config(), target.disabled(), version, user);
            }
            history(model, version, "ROLLBACK", target.config(), target.disabled(), user);
            return version;
        });
    }

    public List<History> history(String model) {
        return jdbc.query("""
                SELECT version, action, config, disabled, updated_by, changed_at FROM model_route_history
                WHERE model = ? ORDER BY version DESC LIMIT 50""", this::mapHistory, model);
    }

    private long change(String model, String action, String config, boolean disabled, String user) {
        return write.execute(status -> {
            long version = bump();
            upsert(model, config, disabled, version, user);
            history(model, version, action, config, disabled, user);
            return version;
        });
    }

    private void upsert(String model, String config, boolean disabled, long version, String user) {
        jdbc.update("""
                INSERT INTO model_routes (model, config, disabled, version, updated_by) VALUES (?, ?, ?, ?, ?)
                ON DUPLICATE KEY UPDATE config = VALUES(config), disabled = VALUES(disabled),
                                        version = VALUES(version), updated_by = VALUES(updated_by)""",
                model, config, disabled, version, user);
    }

    private void history(String model, long version, String action, String config, boolean disabled, String user) {
        jdbc.update("""
                INSERT INTO model_route_history (model, version, action, config, disabled, updated_by)
                VALUES (?, ?, ?, ?, ?, ?)""", model, version, action, config, disabled, user);
    }

    /** 版本号加一并返回新值。LAST_INSERT_ID(expr) 让同一个连接上的 SELECT LAST_INSERT_ID() 拿到这个值，一次往返、原子 */
    private long bump() {
        jdbc.update("UPDATE config_versions SET version = LAST_INSERT_ID(version + 1) WHERE name = 'routes'");
        Long version = jdbc.queryForObject("SELECT LAST_INSERT_ID()", Long.class);
        return version == null ? 0 : version;
    }

    private History mapHistory(java.sql.ResultSet rs, int row) throws java.sql.SQLException {
        return new History(rs.getLong("version"), rs.getString("action"), rs.getString("config"),
                rs.getBoolean("disabled"), rs.getString("updated_by"), rs.getTimestamp("changed_at"));
    }

    GatewayProperties.ModelRoute parse(String config) {
        return json.readValue(config, GatewayProperties.ModelRoute.class);
    }
}
