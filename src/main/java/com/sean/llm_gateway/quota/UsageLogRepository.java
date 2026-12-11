package com.sean.llm_gateway.quota;

import java.sql.Timestamp;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * usage_logs 表的读写。批量写入用 JdbcTemplate.batchUpdate：
 * 一批几百条只需要一次网络往返（配合 JDBC 参数 rewriteBatchedStatements=true，
 * MySQL 驱动会把它们改写成一条多值 INSERT）。
 */
@Repository
public class UsageLogRepository {

    private static final String INSERT = """
            INSERT INTO usage_logs (request_id, key_id, model, provider, stream, status, outcome,
                                    prompt_tokens, completion_tokens, usage_estimated, cost_micros,
                                    ttft_ms, latency_ms, created_at, redis_pending, attempts, client, request_hash)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""";

    private static final String DEDUCT = """
            UPDATE api_keys SET balance_micros = balance_micros - ? WHERE id = ? AND balance_micros IS NOT NULL""";

    private final JdbcTemplate jdbc;
    private final TransactionTemplate transaction;

    public UsageLogRepository(JdbcTemplate jdbc, TransactionTemplate transaction) {
        this.jdbc = jdbc;
        this.transaction = transaction;
    }

    /**
     * 在同一个事务里：插入这一批日志，并按 key 汇总扣减数据库余额。
     * 同一个事务保证"日志写了、钱没扣"或"钱扣了、日志没写"都不会发生。
     * 按 key 汇总后再扣：一批里同一个 key 有 300 条记录，只需要更新 1 次，而不是 300 次。
     *
     * 幂等：同一条记录可能被写不止一次（写库失败重试、落盘后补写）。
     * 最危险的情况是事务其实提交成功了，只是确认回包时网络断了，网关以为失败又写了一遍。
     * 所以先查出这一批里哪些 request_id 已经在库里，只插入和扣费剩下的；
     * request_id 上的唯一索引兜底，就算这里判断漏了，重复插入也会让整个事务回滚，不会多扣钱。
     *
     * @return 这次真正新写入的条数（已经存在而被跳过的不算）
     */
    public int saveBatch(List<UsageRecord> batch) {
        if (batch.isEmpty()) {
            return 0;
        }
        Integer inserted = transaction.execute(status -> {
            Set<String> existing = existingRequestIds(batch);
            List<UsageRecord> fresh = batch.stream().filter(r -> !existing.contains(r.requestId())).toList();
            if (fresh.isEmpty()) {
                return 0;
            }
            jdbc.batchUpdate(INSERT, fresh, fresh.size(), (ps, r) -> {
                ps.setString(1, r.requestId());
                ps.setLong(2, r.keyId());
                ps.setString(3, r.model());
                ps.setString(4, r.provider());
                ps.setBoolean(5, r.stream());
                ps.setInt(6, r.status());
                ps.setString(7, r.outcome());
                ps.setInt(8, r.promptTokens());
                ps.setInt(9, r.completionTokens());
                ps.setBoolean(10, r.usageEstimated());
                ps.setLong(11, r.costMicros());
                if (r.ttftMs() == null) {
                    ps.setNull(12, Types.INTEGER);
                } else {
                    ps.setInt(12, r.ttftMs());
                }
                ps.setInt(13, r.latencyMs());
                ps.setTimestamp(14, Timestamp.valueOf(r.createdAt()));
                // 不计费的 key 没有余额可对，不用等对账
                ps.setBoolean(15, r.redisPending() && r.metered());
                ps.setInt(16, Math.max(1, r.attempts()));
                ps.setString(17, r.client());
                ps.setString(18, r.requestHash());
            });
            List<Object[]> deductions = deductions(fresh);
            if (!deductions.isEmpty()) {
                jdbc.batchUpdate(DEDUCT, deductions);
            }
            return fresh.size();
        });
        return inserted == null ? 0 : inserted;
    }

    /** 一条 IN 查询找出这一批里已经写过的 request_id，走唯一索引。 */
    private Set<String> existingRequestIds(List<UsageRecord> batch) {
        List<String> ids = batch.stream().map(UsageRecord::requestId).distinct().toList();
        String placeholders = String.join(",", Collections.nCopies(ids.size(), "?"));
        return new HashSet<>(jdbc.queryForList(
                "SELECT request_id FROM usage_logs WHERE request_id IN (" + placeholders + ")",
                String.class, ids.toArray()));
    }

    private static List<Object[]> deductions(List<UsageRecord> records) {
        Map<Long, Long> costByKey = records.stream()
                .filter(r -> r.metered() && r.costMicros() > 0)
                .collect(Collectors.groupingBy(UsageRecord::keyId, Collectors.summingLong(UsageRecord::costMicros)));
        List<Object[]> deductions = new ArrayList<>();
        costByKey.forEach((keyId, cost) -> deductions.add(new Object[] {cost, keyId}));
        return deductions;
    }

    /** 一条等对账的用量：Redis 余额还欠它的结算。 */
    public record Pending(long id, String requestId, long keyId, long costMicros) {
    }

    /** 数据库余额，和同一时刻还在等对账的请求：在一个事务里读，彼此一致。 */
    public record BalanceSnapshot(Long balanceMicros, List<String> pendingRequestIds) {
    }

    public List<Pending> pending(int limit) {
        return jdbc.query("""
                SELECT id, request_id, key_id, cost_micros FROM usage_logs
                WHERE redis_pending = TRUE ORDER BY id LIMIT ?""",
                (rs, i) -> new Pending(rs.getLong(1), rs.getString(2), rs.getLong(3), rs.getLong(4)), limit);
    }

    public int pendingCount() {
        Integer count = jdbc.queryForObject("SELECT COUNT(*) FROM usage_logs WHERE redis_pending = TRUE", Integer.class);
        return count == null ? 0 : count;
    }

    public void clearPending(Collection<String> requestIds) {
        if (requestIds.isEmpty()) {
            return;
        }
        String placeholders = String.join(",", Collections.nCopies(requestIds.size(), "?"));
        jdbc.update("UPDATE usage_logs SET redis_pending = FALSE WHERE request_id IN (" + placeholders + ")",
                requestIds.toArray());
    }

    public BalanceSnapshot balanceWithPending(long keyId) {
        return transaction.execute(status -> {
            List<Long> balance = jdbc.query("SELECT balance_micros FROM api_keys WHERE id = ?",
                    (rs, i) -> {
                        long value = rs.getLong(1);
                        return rs.wasNull() ? null : value;
                    }, keyId);
            List<String> pending = jdbc.queryForList(
                    "SELECT request_id FROM usage_logs WHERE key_id = ? AND redis_pending = TRUE",
                    String.class, keyId);
            return new BalanceSnapshot(balance.isEmpty() ? null : balance.get(0), pending);
        });
    }

    /** 某个 key 最近的请求记录，给管理接口用。 */
    public List<Map<String, Object>> recent(long keyId, int limit) {
        return jdbc.queryForList("""
                SELECT request_id, model, provider, stream, status, outcome, prompt_tokens, completion_tokens,
                       usage_estimated, cost_micros, ttft_ms, latency_ms, attempts, client, created_at
                FROM usage_logs WHERE key_id = ? ORDER BY id DESC LIMIT ?""", keyId, limit);
    }

    /** 某个 key 的累计用量。走 (key_id, created_at) 索引。 */
    /** 最近几分钟里，这个 key 的请求按来源分：各发了多少、被限流多少。来源没报的记为 "(unlabelled)"。 */
    public List<Map<String, Object>> byClient(long keyId, int minutes) {
        return jdbc.queryForList("""
                SELECT COALESCE(client, '(unlabelled)') AS client,
                       COUNT(*) AS requests,
                       SUM(outcome = 'RATE_LIMITED') AS rate_limited
                FROM usage_logs
                WHERE key_id = ? AND created_at >= NOW(3) - INTERVAL ? MINUTE
                GROUP BY COALESCE(client, '(unlabelled)')
                ORDER BY requests DESC""", keyId, minutes);
    }

    /**
     * 完全相同的请求有多少：最近 hours 小时里每个成功的请求，如果同一个 key 在它之前 windowMinutes 分钟内
     * 发过指纹相同的请求，就算一次重复。按来源分开：评测反复跑同一组题，重复率天然偏高，不能和真实用户混在一起。
     */
    public List<Map<String, Object>> repeats(long keyId, int hours, int windowMinutes) {
        return jdbc.queryForList("""
                SELECT COALESCE(u.client, '(unlabelled)') AS client,
                       COUNT(*) AS requests,
                       SUM(EXISTS (SELECT 1 FROM usage_logs p
                                   WHERE p.key_id = u.key_id AND p.request_hash = u.request_hash
                                     AND p.outcome = 'OK'
                                     AND p.created_at < u.created_at
                                     AND p.created_at >= u.created_at - INTERVAL ? MINUTE)) AS repeats
                FROM usage_logs u
                WHERE u.key_id = ? AND u.outcome = 'OK' AND u.request_hash IS NOT NULL
                  AND u.created_at >= NOW(3) - INTERVAL ? HOUR
                GROUP BY COALESCE(u.client, '(unlabelled)')
                ORDER BY requests DESC""", windowMinutes, keyId, hours);
    }

    public Map<String, Object> totals(long keyId) {
        return jdbc.queryForMap("""
                SELECT COUNT(*) AS requests,
                       COALESCE(SUM(prompt_tokens), 0) AS prompt_tokens,
                       COALESCE(SUM(completion_tokens), 0) AS completion_tokens,
                       COALESCE(SUM(cost_micros), 0) AS cost_micros
                FROM usage_logs WHERE key_id = ?""", keyId);
    }
}
