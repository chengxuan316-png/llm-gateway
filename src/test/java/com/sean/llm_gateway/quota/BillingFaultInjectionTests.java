package com.sean.llm_gateway.quota;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import java.util.function.BooleanSupplier;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

import com.sean.llm_gateway.TestcontainersConfiguration;
import com.sean.llm_gateway.auth.ApiKeyInfo;
import com.sean.llm_gateway.auth.ApiKeyService;
import com.sean.llm_gateway.provider.ResolvedRoute;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import tools.jackson.databind.json.JsonMapper;

/**
 * 计费状态机的故障注入实验，跑在真实 Redis 和 MySQL 上。
 *
 * 每个实验：准入（预扣）→ 在某一步注入故障（进程被强杀、断电、磁盘写不进、数据库挂、Redis 结算失败）→
 * "重启"（同一个日志目录上起一个新的写库线程）→ 恢复（预扣到期退回 + 对账）→ 核对三条不变量：
 *
 *   1. 每个请求在 usage_logs 里最多一行（不重复计费）
 *   2. 数据库余额 = 初始余额 − 这个 key 所有账单的费用（账单和扣款在一起，不会只有一边）
 *   3. Redis 余额 = 数据库余额，且没有待对账的行（两边最终一致）
 *
 * 每个请求预扣 210（10 输入 + 100 输出 token），实际花 50。
 */
@SpringBootTest
@Import(TestcontainersConfiguration.class)
class BillingFaultInjectionTests {

    private static final long INITIAL = 1_000_000L;
    private static final long COST = 50;
    private static final ResolvedRoute ROUTE =
            new ResolvedRoute("m", "m", "p", null, null, BigDecimal.ONE, BigDecimal.valueOf(2));

    @Autowired
    QuotaService quota;
    @Autowired
    ApiKeyService apiKeyService;
    @Autowired
    BalanceReconciler reconciler;
    @Autowired
    StringRedisTemplate redis;
    @Autowired
    JdbcTemplate jdbc;
    @Autowired
    TransactionTemplate transaction;

    @TempDir
    Path dir;

    private final JsonMapper json = JsonMapper.builder().build();
    private final List<UsageLogWriter> writers = new ArrayList<>();
    private FaultyRepository repository;
    private ApiKeyInfo key;

    @BeforeEach
    void freshKey() {
        repository = new FaultyRepository(jdbc, transaction);
        long id = apiKeyService.create(new ApiKeyService.KeySpec("chaos", null, null, null, INITIAL)).id();
        key = new ApiKeyInfo(id, "chaos", "ACTIVE", null, null, null, true);
    }

    @AfterEach
    void stopWriters() {
        for (UsageLogWriter writer : writers) {
            try {
                writer.stop();
            } catch (Exception ignored) {
                // 已经"崩溃"的实例
            }
        }
    }

    // ------------------------------------------------------------ 进程在每一步之间被 kill -9

    @Test
    void crashAfterReservingBeforeRecording() throws Exception {
        UsageLogWriter writer = start();
        admit(); // 准入预扣之后、记账之前进程死了：没有任何账单
        writer.crashForTest();
        restartAndRecover();
        assertConsistent(0);
    }

    @Test
    void crashAfterRecordingBeforeFsync() throws Exception {
        crashAt(UsageSettlement.Stage.RECORDED, false);
        assertConsistent(1); // 页缓存属于内核，进程死了记录还在
    }

    @Test
    void crashAfterFsyncBeforeSettling() throws Exception {
        crashAt(UsageSettlement.Stage.DURABLE, false);
        assertConsistent(1); // Redis 没结算：记录带 redis_pending 写库，对账补上
    }

    @Test
    void crashAfterSettlingBeforeTheResultIsWritten() throws Exception {
        crashAt(UsageSettlement.Stage.SETTLED, false);
        assertConsistent(1); // Redis 结算过了，但日志里没有结果：按待对账写库，对账看到"已结算"标记跳过
    }

    @Test
    void crashAfterTheResultBeforeTheDatabaseWrite() throws Exception {
        crashAt(UsageSettlement.Stage.ACKNOWLEDGED, false);
        assertConsistent(1);
    }

    @Test
    void crashAfterTheDatabaseWriteBeforeTheCheckpoint() throws Exception {
        UsageLogWriter writer = start();
        writer.afterDatabaseWrite = () -> {
            throw new UsageLogWriter.SimulatedCrash("after the database write");
        };
        complete(writer, quota, admit(), true);
        await(() -> rows() == 1); // 写进库了，但检查点没前进
        writer.crashForTest();
        restartAndRecover(); // 重启后同一批再写一遍，按 request_id 去重
        assertConsistent(1);
    }

    // ------------------------------------------------------------ 断电：没 fsync 的内容随页缓存一起没了

    @Test
    void powerLossAfterSettlingKeepsTheRecordWhenItWasFsyncedFirst() throws Exception {
        crashAt(UsageSettlement.Stage.SETTLED, true);
        assertConsistent(1);
    }

    @Test
    void withoutFsyncBeforeSettlingAPowerLossLeavesRedisChargedWithNoBill() throws Exception {
        // 对照组：关掉"结算前先落盘"，断电正好发生在结算之后、fsync 之前。
        // 这就是改造之前的窗口：Redis 扣了钱，数据库永远没有这笔账单
        UsageLogWriter writer = start(Duration.ofHours(1)); // fsync 间隔拉长，让窗口必然出现
        UsageSettlement settlement = new UsageSettlement(writer, quota, false);
        settlement.crashpoint = crashAt(UsageSettlement.Stage.SETTLED);
        try {
            settlement.complete(usage(admitted()), admitted, 150, COST);
        } catch (UsageLogWriter.SimulatedCrash expected) {
            powerLoss(writer);
        }
        restartAndRecover();
        assertThat(rows()).isZero();
        assertThat(databaseBalance()).isEqualTo(INITIAL);
        assertThat(redisBalance()).as("Redis charged, but there is no bill").isEqualTo(INITIAL - COST);
    }

    // ------------------------------------------------------------ 不崩溃的故障

    @Test
    void journalFullFallsBackToTheDatabase() throws Exception {
        UsageLogWriter writer = start();
        writer.journal().failAppends = true;
        UsageSettlement.Result result = complete(writer, quota, admit(), true);
        assertThat(result.stored()).isEqualTo(UsageLogWriter.Stored.DATABASE);
        assertThat(rows()).isEqualTo(1); // 同步写进去了
        writer.journal().failAppends = false;
        recover(writer);
        assertConsistent(1);
    }

    @Test
    void fsyncFailureFallsBackToTheDatabaseAndTheJournalCopyIsNotBilledTwice() throws Exception {
        UsageLogWriter writer = start();
        writer.journal().failFsyncs = true;
        UsageSettlement.Result result = complete(writer, quota, admit(), true);
        assertThat(result.stored()).isEqualTo(UsageLogWriter.Stored.DATABASE);
        writer.journal().failFsyncs = false;
        // 日志里也有一份（追加成功了，只是没刷下去），宽限期后照样写库：按 request_id 跳过
        recover(writer);
        assertConsistent(1);
    }

    @Test
    void whenNeitherTheJournalNorTheDatabaseWorksNothingIsChargedAndMeteredRequestsPause() throws Exception {
        UsageLogWriter writer = start();
        writer.journal().failAppends = true;
        repository.down = true;
        UsageSettlement.Result result = complete(writer, quota, admit(), true);
        assertThat(result.stored()).isEqualTo(UsageLogWriter.Stored.LOST);
        assertThat(writer.acceptingMetered()).as("metered requests paused").isFalse();

        // 预扣到期退回：两边都没收这笔钱。少收一次，但不会"扣了钱却没有账单"
        quota.releaseExpired(System.currentTimeMillis() + Duration.ofMinutes(16).toMillis());
        assertConsistent(0);

        // 数据库恢复：过了探测间隔，下一个请求探测成功就恢复（日志还坏着，记录直接写库）
        repository.down = false;
        Thread.sleep(250);
        assertThat(writer.acceptingMetered()).isTrue();
    }

    @Test
    void aDatabaseOutageOnlyDelaysTheBill() throws Exception {
        UsageLogWriter writer = start();
        repository.down = true;
        complete(writer, quota, admit(), true);
        complete(writer, quota, admit(), true);
        Thread.sleep(500);
        assertThat(rows()).isZero();
        repository.down = false;
        recover(writer);
        assertConsistent(2);
    }

    @Test
    void aFailedRedisSettlementIsReconciledOnce() throws Exception {
        UsageLogWriter writer = start();
        QuotaService redisDown = spy(quota);
        doReturn(false).when(redisDown).settle(any(), anyInt(), anyLong());
        UsageSettlement.Result result = complete(writer, redisDown, admit(), true);
        assertThat(result.redisPending()).isTrue();
        recover(writer);
        assertConsistent(1);
    }

    @Test
    void aSettlementThatRanInRedisButTimedOutIsNotChargedTwice() throws Exception {
        // Lua 脚本在 Redis 里执行成功了，回包超时，网关以为失败
        UsageLogWriter writer = start();
        QuotaService timesOut = spy(quota);
        doAnswer(call -> {
            call.callRealMethod();
            return false;
        }).when(timesOut).settle(any(), anyInt(), anyLong());
        complete(writer, timesOut, admit(), true);
        recover(writer);
        assertConsistent(1);
    }

    // ------------------------------------------------------------ 随机组合

    @Test
    void randomFaultsAcrossManyRequestsKeepEveryInvariant() throws Exception {
        Random random = new Random(7);
        UsageSettlement.Stage[] stages = UsageSettlement.Stage.values();
        int expectedRows = 0;
        UsageLogWriter writer = start();
        for (int round = 0; round < 40; round++) {
            int kind = random.nextInt(6);
            QuotaService.Allowed admission = admit();
            switch (kind) {
                case 0 -> { // 正常
                    complete(writer, quota, admission, true);
                    expectedRows++;
                }
                case 1 -> { // 某一步之后进程被强杀
                    UsageSettlement settlement = new UsageSettlement(writer, quota, true);
                    settlement.crashpoint = crashAt(stages[random.nextInt(stages.length)]);
                    try {
                        settlement.complete(usage(admission), admission, 150, COST);
                    } catch (UsageLogWriter.SimulatedCrash crashed) {
                        writer.crashForTest();
                        writer = start();
                    }
                    expectedRows++;
                }
                case 2 -> { // 记账之前进程被强杀
                    writer.crashForTest();
                    writer = start();
                }
                case 3 -> { // Redis 结算失败
                    QuotaService redisDown = spy(quota);
                    doReturn(false).when(redisDown).settle(any(), anyInt(), anyLong());
                    complete(writer, redisDown, admission, true);
                    expectedRows++;
                }
                case 4 -> { // 数据库暂时挂了
                    repository.down = true;
                    complete(writer, quota, admission, true);
                    repository.down = false;
                    expectedRows++;
                }
                default -> { // 日志写不进去
                    writer.journal().failAppends = true;
                    complete(writer, quota, admission, true);
                    writer.journal().failAppends = false;
                    expectedRows++;
                }
            }
        }
        recover(writer);
        assertConsistent(expectedRows);
    }

    // ------------------------------------------------------------ helpers

    private QuotaService.Allowed admitted;

    private QuotaService.Allowed admit() {
        admitted = (QuotaService.Allowed) quota.admit(key, ROUTE, 10, 100, UUID.randomUUID().toString());
        return admitted;
    }

    private QuotaService.Allowed admitted() {
        return admit();
    }

    private UsageRecord usage(QuotaService.Allowed admission) {
        return new UsageRecord(admission.admission().requestId(), key.id(), true, "m", "p", true, 200, "OK",
                50, 50, false, COST, 100, 300, LocalDateTime.now(), false, 1, "chaos", null);
    }

    private UsageSettlement.Result complete(UsageLogWriter writer, QuotaService quotaService,
                                            QuotaService.Allowed admission, boolean syncBeforeSettle) {
        return new UsageSettlement(writer, quotaService, syncBeforeSettle)
                .complete(usage(admission), admission, 150, COST);
    }

    /** 在某一步之后进程被强杀；powerLoss 为 true 时同时断电（没 fsync 的内容丢失） */
    private void crashAt(UsageSettlement.Stage stage, boolean powerLoss) throws Exception {
        UsageLogWriter writer = start(powerLoss ? Duration.ofHours(1) : Duration.ofMillis(10));
        UsageSettlement settlement = new UsageSettlement(writer, quota, true);
        settlement.crashpoint = crashAt(stage);
        QuotaService.Allowed admission = admit();
        try {
            settlement.complete(usage(admission), admission, 150, COST);
            throw new AssertionError("expected a crash at " + stage);
        } catch (UsageLogWriter.SimulatedCrash crashed) {
            if (powerLoss) {
                powerLoss(writer);
            } else {
                writer.crashForTest();
            }
        }
        restartAndRecover();
    }

    private static java.util.function.Consumer<UsageSettlement.Stage> crashAt(UsageSettlement.Stage target) {
        return stage -> {
            if (stage == target) {
                throw new UsageLogWriter.SimulatedCrash("after " + stage);
            }
        };
    }

    /** 断电：进程没了，页缓存里没刷下去的内容也没了。把正在写的段截到已经 fsync 的位置 */
    private void powerLoss(UsageLogWriter writer) throws IOException {
        UsageJournal journal = writer.journal();
        long durable = journal.durablePosition();
        Path segment = journal.file(journal.activeSeq());
        writer.crashForTest();
        try (FileChannel channel = FileChannel.open(segment, StandardOpenOption.WRITE)) {
            channel.truncate(durable); // 每个写库线程启动都开新段，所以段内偏移就是这次启动后的累计位置
        }
    }

    private UsageLogWriter start() {
        return start(Duration.ofMillis(10));
    }

    private UsageLogWriter start(Duration fsyncInterval) {
        UsageLogWriter writer = new UsageLogWriter(repository, json, new SimpleMeterRegistry(), dir, 1 << 24,
                fsyncInterval, 100, Duration.ofMillis(20), dir.resolve("no-legacy"),
                Duration.ofMillis(300), Duration.ofMillis(200));
        writers.add(writer);
        writer.start();
        return writer;
    }

    private void restartAndRecover() throws Exception {
        recover(start());
    }

    /** 等日志全部写库，然后做恢复：退回过期预扣、对账 */
    private void recover(UsageLogWriter writer) throws Exception {
        await(() -> writer.lagBytes() == 0);
        quota.releaseExpired(System.currentTimeMillis() + Duration.ofMinutes(16).toMillis());
        reconciler.reconcileOnce();
    }

    private void assertConsistent(int expectedRows) {
        assertThat(jdbc.queryForObject("""
                SELECT COUNT(*) FROM (SELECT request_id FROM usage_logs WHERE key_id = ?
                                      GROUP BY request_id HAVING COUNT(*) > 1) d""", Integer.class, key.id()))
                .as("no request billed twice").isZero();
        assertThat(rows()).as("bills").isEqualTo(expectedRows);
        long billed = jdbc.queryForObject("SELECT COALESCE(SUM(cost_micros), 0) FROM usage_logs WHERE key_id = ?",
                Long.class, key.id());
        assertThat(databaseBalance()).as("database balance matches the bills").isEqualTo(INITIAL - billed);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM usage_logs WHERE key_id = ? AND redis_pending",
                Integer.class, key.id())).as("nothing left to reconcile").isZero();
        assertThat(redisBalance()).as("Redis matches the database").isEqualTo(databaseBalance());
    }

    private int rows() {
        return jdbc.queryForObject("SELECT COUNT(*) FROM usage_logs WHERE key_id = ?", Integer.class, key.id());
    }

    private long databaseBalance() {
        return jdbc.queryForObject("SELECT balance_micros FROM api_keys WHERE id = ?", Long.class, key.id());
    }

    private long redisBalance() {
        return Long.parseLong(redis.opsForValue().get(QuotaService.balanceKey(key.id())));
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 15_000;
        while (!condition.getAsBoolean()) {
            if (System.currentTimeMillis() > deadline) {
                throw new AssertionError("condition not met within 15s");
            }
            Thread.sleep(20);
        }
    }

    /** 真仓库，但可以让它"挂掉"：写库、清标记、探测都失败，和数据库连不上时一样 */
    static final class FaultyRepository extends UsageLogRepository {
        volatile boolean down;

        FaultyRepository(JdbcTemplate jdbc, TransactionTemplate transaction) {
            super(jdbc, transaction);
        }

        @Override
        public int saveBatch(List<UsageRecord> batch, java.util.Set<String> settledEarlier) {
            if (down) {
                throw new DataAccessResourceFailureException("database is down");
            }
            return super.saveBatch(batch, settledEarlier);
        }

        @Override
        public void clearPending(java.util.Collection<String> requestIds) {
            if (down) {
                throw new DataAccessResourceFailureException("database is down");
            }
            super.clearPending(requestIds);
        }

        @Override
        public boolean reachable() {
            return !down && super.reachable();
        }
    }
}
