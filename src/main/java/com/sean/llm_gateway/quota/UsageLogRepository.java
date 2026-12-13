package com.sean.llm_gateway.quota;

import java.sql.Timestamp;
import java.sql.Types;
import java.util.ArrayList;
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
                                    ttft_ms, latency_ms, created_at, redis_pending, attempts, client, request_hash,
                                    estimator, est_prompt_tokens, est_completion_tokens, output_chunks, redis_version)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""";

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
        return saveBatch(batch, Map.of()).inserted();
    }

    /**
     * @param inserted     这次真正新写入的条数（已经存在而被跳过的不算）
     * @param settledNow   写进库时不需要对账的计费账单（费用已经扣在当前版本的 Redis 余额上）：它们的"已结算"标记可以删了
     */
    public record Saved(int inserted, Map<Long, List<String>> settledNow) {
        static final Saved NOTHING = new Saved(0, Map.of());
    }

    /**
     * @param settledEarlier 之前已经按待对账写进库、后来才收到结算结果的请求（请求 ID → 费用扣在哪个版本上）：
     *                       在同一个事务里清掉标记，前提是这个版本仍是 key 的当前版本（见 {@link #markSettled}）
     */
    /** 批次内部按 request_id 去重的结果：kept 每个 ID 一条；conflicts 是同一个 ID 但计费内容不同的全部记录 */
    public record Deduped(List<UsageRecord> kept, List<UsageRecord> conflicts) {
    }

    /** 同一个 request_id 在一批里出现了多次、而且计费内容不一样：不知道哪条是对的，不能替人选一条入账 */
    public static final class ConflictingDuplicateException extends IllegalArgumentException {
        private final transient List<UsageRecord> records;

        public ConflictingDuplicateException(List<UsageRecord> records) {
            super("conflicting usage records for request "
                    + records.stream().map(UsageRecord::requestId).distinct().toList());
            this.records = List.copyOf(records);
        }

        public List<UsageRecord> records() {
            return records;
        }
    }

    /**
     * 批次内部按 request_id 去重。数据库里已有的 ID 由 saveBatch 过滤，但同一批里的两条相同 ID 都是"新"的，
     * 一起插入会撞唯一索引，整个事务回滚；而撞唯一索引被当成"可以重试"（并发写同一批时确实是），
     * 结果是同一批永远写不进去，Kafka 那边整个分区卡住。
     *
     * 计费内容（key、是否计费、模型、token 数、费用）相同的，是同一条账单被发了两次：留第一条。
     * 计费内容不同的：留下哪条都可能记错账，全部挑出来（conflicts），由调用方送去人工处理。
     */
    public static Deduped dedupe(List<UsageRecord> records) {
        Map<String, UsageRecord> first = new java.util.LinkedHashMap<>();
        Set<String> conflicting = new java.util.HashSet<>();
        for (UsageRecord r : records) {
            UsageRecord seen = first.putIfAbsent(r.requestId(), r);
            if (seen != null && !sameCharge(seen, r)) {
                conflicting.add(r.requestId());
            }
        }
        if (first.size() == records.size()) {
            return new Deduped(records, List.of());
        }
        List<UsageRecord> kept = first.values().stream().filter(r -> !conflicting.contains(r.requestId())).toList();
        List<UsageRecord> conflicts = records.stream().filter(r -> conflicting.contains(r.requestId())).toList();
        return new Deduped(kept, conflicts);
    }

    private static boolean sameCharge(UsageRecord a, UsageRecord b) {
        return a.keyId() == b.keyId() && a.metered() == b.metered() && a.costMicros() == b.costMicros()
                && a.promptTokens() == b.promptTokens() && a.completionTokens() == b.completionTokens()
                && java.util.Objects.equals(a.model(), b.model());
    }

    public Saved saveBatch(List<UsageRecord> records, Map<String, Long> settledEarlier) {
        Deduped deduped = dedupe(records);
        if (!deduped.conflicts().isEmpty()) {
            throw new ConflictingDuplicateException(deduped.conflicts());
        }
        List<UsageRecord> batch = deduped.kept();
        if (batch.isEmpty()) {
            settledEarlier.forEach(this::markSettled);
            return Saved.NOTHING;
        }
        Saved saved = transaction.execute(status -> {
            Set<String> existing = existingRequestIds(batch);
            List<UsageRecord> fresh = batch.stream().filter(r -> !existing.contains(r.requestId())).toList();
            // 锁住这一批涉及的计费 key（按 id 排序加锁，多个写库线程之间不会死锁），读出它们当前的余额版本。
            // 费用扣在旧版本上的账单：那份 Redis 余额已经被重建，重建用的快照里没有这条账单（它现在才入库），
            // 所以要标成待对账，扣在新版本上。
            // 加锁顺序和重建余额一样：先 api_keys 的行，再 usage_logs 的行。反过来（先更新账单行再锁 key）会和重建死锁
            Map<Long, Long> versions = lockKeyVersions(fresh);
            settledEarlier.forEach(this::markSettled);
            if (fresh.isEmpty()) {
                return Saved.NOTHING;
            }
            Map<Long, List<String>> settledNow = new java.util.HashMap<>();
            Map<String, Boolean> pending = new java.util.HashMap<>();
            for (UsageRecord r : fresh) {
                boolean p = r.metered() && (r.redisPending()
                        || (r.redisVersion() != null && r.redisVersion() < versions.getOrDefault(r.keyId(), 0L)));
                if (r.metered() && !p) {
                    settledNow.computeIfAbsent(r.keyId(), k -> new ArrayList<>()).add(r.requestId());
                }
                pending.put(r.requestId(), p);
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
                ps.setBoolean(15, pending.get(r.requestId()));
                ps.setInt(16, Math.max(1, r.attempts()));
                ps.setString(17, r.client());
                ps.setString(18, r.requestHash());
                ps.setString(19, r.estimator());
                setNullableInt(ps, 20, r.estPromptTokens());
                setNullableInt(ps, 21, r.estCompletionTokens());
                setNullableInt(ps, 22, r.outputChunks());
                if (r.redisVersion() == null || pending.get(r.requestId())) {
                    ps.setNull(23, Types.BIGINT); // 待对账的由对账补上，那时才有版本
                } else {
                    ps.setLong(23, r.redisVersion());
                }
            });
            List<Object[]> deductions = deductions(fresh);
            if (!deductions.isEmpty()) {
                jdbc.batchUpdate(DEDUCT, deductions);
            }
            return new Saved(fresh.size(), settledNow);
        });
        return saved == null ? Saved.NOTHING : saved;
    }

    /** 锁住这些账单涉及的计费 key 的行，返回 key → 当前余额版本 */
    private Map<Long, Long> lockKeyVersions(List<UsageRecord> records) {
        List<Long> ids = records.stream().filter(UsageRecord::metered).map(UsageRecord::keyId).distinct().sorted()
                .toList();
        Map<Long, Long> versions = new java.util.HashMap<>();
        if (ids.isEmpty()) {
            return versions;
        }
        String placeholders = String.join(",", Collections.nCopies(ids.size(), "?"));
        jdbc.query("SELECT id, balance_version FROM api_keys WHERE id IN (" + placeholders + ") ORDER BY id FOR UPDATE",
                rs -> {
                    versions.put(rs.getLong(1), rs.getLong(2));
                }, ids.toArray());
        return versions;
    }

    /**
     * 一条已经按待对账入库的账单，后来收到了结算结果（费用扣在 version 版本上）：清掉待对账标记。
     * 只在这个版本仍是 key 的当前版本时清：如果余额在这之后又重建过，而这条账单入库晚于重建，
     * 新余额里没有它，还得靠对账扣在新版本上。
     */
    public void markSettled(String requestId, long version) {
        // 读 key 的当前版本不加锁（加锁会和重建余额形成反序加锁、死锁）。不加锁也对：
        //   - 账单入库之前余额就重建过：那次重建已经提交，这里一定读得到更新的版本，标记留着，交给对账；
        //   - 入库之后、这里之前重建：重建的快照里有这条待对账的账单，已经把它标成"已扣在新版本上"，这里的 UPDATE 什么都不改；
        //   - 这里之后才重建：快照里它已经不是待对账，数据库余额也包含它，新版本本来就算上了
        Long current = jdbc.query("""
                SELECT k.balance_version FROM usage_logs u JOIN api_keys k ON k.id = u.key_id
                WHERE u.request_id = ?""", rs -> rs.next() ? rs.getLong(1) : null, requestId);
        if (current == null || current > version) {
            return;
        }
        jdbc.update("UPDATE usage_logs SET redis_pending = FALSE, redis_version = ? WHERE request_id = ? AND redis_pending",
                version, requestId);
    }

    // ------------------------------------------------------------ 余额重建

    /** 重建 Redis 余额用的数据库快照：余额、新分配的版本、快照里还标着待对账的账单 */
    public record ReloadSnapshot(long balanceMicros, long version, List<String> pendingRequestIds) {
    }

    /** 写 Redis 的结果：写入了；已经有人写了（回滚）；Redis 里的版本更新，要从 minVersion 起重新分配 */
    public record Reload(int outcome, long minVersion) {
        public static final Reload LOADED = new Reload(1, 0);
        public static final Reload ALREADY_LOADED = new Reload(0, 0);

        public static Reload retryFrom(long minVersion) {
            return new Reload(-1, minVersion);
        }
    }

    /** Redis 已经写了新余额，数据库事务却没能提交：调用方要把 Redis 里的余额删掉 */
    public static final class CommitFailedAfterLoad extends RuntimeException {
        CommitFailedAfterLoad(Throwable cause) {
            super("balance loaded into Redis but the transaction did not commit", cause);
        }
    }

    /**
     * 在一个事务里重建 Redis 余额：锁住 api_keys 这一行，读余额和待对账的账单，版本加一，
     * 调用 loader 写 Redis（持有行锁期间），写成功才提交并清掉快照里账单的待对账标记。
     *
     * @return false 表示这个 key 不计费（余额为 NULL）
     */
    public boolean reloadBalance(long keyId, java.util.function.Function<ReloadSnapshot, Reload> loader) {
        try {
            return reloadBalanceOnce(keyId, loader);
        } catch (org.springframework.dao.PessimisticLockingFailureException e) {
            // 死锁或锁等待超时：事务已经整个回滚（Redis 没写，或者 CommitFailedAfterLoad 已经交给调用方处理），重试一次
            return reloadBalanceOnce(keyId, loader);
        }
    }

    private boolean reloadBalanceOnce(long keyId, java.util.function.Function<ReloadSnapshot, Reload> loader) {
        boolean[] loaded = {false};
        try {
            Boolean metered = transaction.execute(status -> {
                List<long[]> row = jdbc.query(
                        "SELECT balance_micros, balance_version, balance_micros IS NULL FROM api_keys WHERE id = ? FOR UPDATE",
                        (rs, i) -> new long[] {rs.getLong(1), rs.getLong(2), rs.getBoolean(3) ? 1 : 0}, keyId);
                if (row.isEmpty() || row.get(0)[2] == 1) {
                    return false;
                }
                long balance = row.get(0)[0];
                long version = row.get(0)[1] + 1;
                List<Object[]> pendingRows = jdbc.query(
                        "SELECT id, request_id FROM usage_logs WHERE key_id = ? AND redis_pending = TRUE",
                        (rs, i) -> new Object[] {rs.getLong(1), rs.getString(2)}, keyId);
                List<String> pending = pendingRows.stream().map(r -> (String) r[1]).toList();
                for (int attempt = 0; attempt < 2; attempt++) {
                    jdbc.update("UPDATE api_keys SET balance_version = ? WHERE id = ?", version, keyId);
                    Reload result = loader.apply(new ReloadSnapshot(balance, version, pending));
                    if (result.outcome() == 1) {
                        // Redis 已经写了：从这里起任何失败（包括下面的 UPDATE 死锁）都要把 Redis 里这份余额删掉，
                        // 否则 Redis 里会留着一份数据库没有记下版本的余额
                        loaded[0] = true;
                        if (!pendingRows.isEmpty()) {
                            List<Object> args = new ArrayList<>();
                            args.add(version);
                            pendingRows.forEach(r -> args.add(r[0]));
                            jdbc.update("UPDATE usage_logs SET redis_pending = FALSE, redis_version = ? WHERE id IN ("
                                    + String.join(",", Collections.nCopies(pendingRows.size(), "?")) + ")",
                                    args.toArray());
                        }
                        return true;
                    }
                    if (result.outcome() == 0) {
                        status.setRollbackOnly(); // 别人已经重建了：不占用这个版本号
                        return true;
                    }
                    version = Math.max(version + 1, result.minVersion());
                }
                status.setRollbackOnly();
                return true;
            });
            return metered == null || metered;
        } catch (RuntimeException e) {
            if (loaded[0]) {
                throw new CommitFailedAfterLoad(e);
            }
            throw e;
        }
    }

    // ------------------------------------------------------------ 充值后的余额重置

    /** 充值时记一笔待办：要删掉 Redis 里的旧余额。和加余额在同一条 UPDATE 里 */
    public long topUp(long keyId, long amountMicros) {
        jdbc.update("""
                UPDATE api_keys SET balance_micros = COALESCE(balance_micros, 0) + ?,
                                    balance_reset_seq = balance_reset_seq + 1
                WHERE id = ?""", amountMicros, keyId);
        return jdbc.queryForObject("SELECT balance_reset_seq FROM api_keys WHERE id = ?", Long.class, keyId);
    }

    /** Redis 旧余额已经删掉，待办做到了 seq（之后又有充值的话，那次的待办还在） */
    public void balanceResetDone(long keyId, long seq) {
        jdbc.update("UPDATE api_keys SET balance_reset_done = GREATEST(balance_reset_done, ?) WHERE id = ?", seq, keyId);
    }

    /** 还欠一次"删 Redis 旧余额"的 key：key id → 要做到的序号 */
    public Map<Long, Long> pendingBalanceResets(int limit) {
        Map<Long, Long> pending = new java.util.LinkedHashMap<>();
        jdbc.query("SELECT id, balance_reset_seq FROM api_keys WHERE balance_reset_done < balance_reset_seq LIMIT ?",
                rs -> {
                    pending.put(rs.getLong(1), rs.getLong(2));
                }, limit);
        return pending;
    }

    private static void setNullableInt(java.sql.PreparedStatement ps, int index, Integer value)
            throws java.sql.SQLException {
        if (value == null) {
            ps.setNull(index, Types.INTEGER);
        } else {
            ps.setInt(index, value);
        }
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

    /** 数据库现在能不能连上：暂停计费请求之后用它探测要不要恢复。 */
    public boolean reachable() {
        try {
            jdbc.queryForObject("SELECT 1", Integer.class);
            return true;
        } catch (RuntimeException e) {
            return false;
        }
    }

    /**
     * 认领一批待对账的行并处理：SELECT ... FOR UPDATE SKIP LOCKED，别的实例正在处理（锁着）的行直接跳过。
     * 多实例实验里，不认领时三个实例的对账任务扫的是同一批行，一半的工作是重复的（靠 Redis 标记才没有重复扣钱）。
     * work 返回处理完的请求 ID，在同一个事务里清掉标记、释放行锁。work 抛异常时整批回滚，标记留着下一轮再来
     * （对账脚本按请求 ID 幂等，已经补过的再跑一次只是跳过）。
     */
    public <T> T claimPending(int limit, java.util.function.Function<List<Pending>, ClaimResult<T>> work) {
        return transaction.execute(status -> {
            List<Pending> batch = jdbc.query("""
                    SELECT id, request_id, key_id, cost_micros FROM usage_logs
                    WHERE redis_pending = TRUE ORDER BY id LIMIT ? FOR UPDATE SKIP LOCKED""",
                    (rs, i) -> new Pending(rs.getLong(1), rs.getString(2), rs.getLong(3), rs.getLong(4)), limit);
            ClaimResult<T> result = work.apply(batch);
            // 按主键清：这些行的主键记录已经被上面的 FOR UPDATE 锁住，不用再加新锁。
            // 按 request_id 清要先锁唯一索引上的记录，和重建余额（先锁 key 行、再按索引锁账单行）反序，会死锁
            java.util.Set<String> done = new HashSet<>(result.done());
            List<Long> ids = batch.stream().filter(p -> done.contains(p.requestId())).map(Pending::id).toList();
            if (!ids.isEmpty()) {
                jdbc.update("UPDATE usage_logs SET redis_pending = FALSE WHERE id IN ("
                        + String.join(",", Collections.nCopies(ids.size(), "?")) + ")", ids.toArray());
            }
            return result.value();
        });
    }

    /** @param done 处理完、可以清掉标记的请求 ID */
    public record ClaimResult<T>(List<String> done, T value) {
    }

    public int pendingCount() {
        Integer count = jdbc.queryForObject("SELECT COUNT(*) FROM usage_logs WHERE redis_pending = TRUE", Integer.class);
        return count == null ? 0 : count;
    }

    /** 某个 key 最近的请求记录，给管理接口用。 */
    public List<Map<String, Object>> recent(long keyId, int limit) {
        return jdbc.queryForList("""
                SELECT request_id, model, provider, stream, status, outcome, prompt_tokens, completion_tokens,
                       usage_estimated, cost_micros, redis_pending, ttft_ms, latency_ms, attempts, client, created_at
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

    /**
     * 估算误差：上游返回了真实 usage、又做了影子估算的请求，按模型、来源、估算方式分组，
     * 对比分词器估算和旧的按 chunk 数估算，各自的平均相对误差（MAPE）和总量比。
     */
    public List<Map<String, Object>> estimateAccuracy(long keyId, int hours) {
        return jdbc.queryForList("""
                SELECT model, COALESCE(client, '(unlabelled)') AS client, estimator,
                       COUNT(*) AS requests,
                       SUM(completion_tokens) AS completion_tokens,
                       SUM(est_completion_tokens) AS est_completion_tokens,
                       SUM(output_chunks) AS output_chunks,
                       AVG(ABS(est_completion_tokens - completion_tokens) / completion_tokens) AS completion_mape,
                       AVG(ABS(output_chunks - completion_tokens) / completion_tokens) AS chunk_mape,
                       SUM(prompt_tokens) AS prompt_tokens,
                       SUM(est_prompt_tokens) AS est_prompt_tokens,
                       AVG(ABS(est_prompt_tokens - prompt_tokens) / prompt_tokens) AS prompt_mape
                FROM usage_logs
                WHERE key_id = ? AND NOT usage_estimated AND est_completion_tokens IS NOT NULL
                  AND completion_tokens > 0 AND prompt_tokens > 0
                  AND created_at >= NOW(3) - INTERVAL ? HOUR
                GROUP BY model, COALESCE(client, '(unlabelled)'), estimator
                ORDER BY model, client""", keyId, hours);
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
