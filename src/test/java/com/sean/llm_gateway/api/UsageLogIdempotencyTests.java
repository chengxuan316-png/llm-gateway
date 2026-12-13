package com.sean.llm_gateway.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;

import com.sean.llm_gateway.auth.ApiKeyService;
import com.sean.llm_gateway.quota.UsageLogRepository;
import com.sean.llm_gateway.quota.UsageRecord;

/**
 * 在真实的 MySQL 上验证：同一批用量日志写两次（重试、补写），只记一次账、只扣一次钱。
 */
class UsageLogIdempotencyTests extends GatewayTestSupport {

    @Autowired
    UsageLogRepository repository;

    @Autowired
    JdbcTemplate jdbc;

    @Test
    void writingTheSameRecordsAgainNeitherDuplicatesLogsNorDeductsTwice() {
        ApiKeyService.CreatedKey key = apiKeyService.create(
                new ApiKeyService.KeySpec("idempotent", null, null, null, 1_000_000L));
        UsageRecord first = record(key.id(), 100);
        UsageRecord second = record(key.id(), 30);

        assertThat(repository.saveBatch(List.of(first))).isEqualTo(1);
        // 第二次：first 已经写过（比如上次事务提交了但回包丢了），second 是新的
        assertThat(repository.saveBatch(List.of(first, second))).isEqualTo(1);
        assertThat(repository.saveBatch(List.of(first, second))).isZero();

        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM usage_logs WHERE key_id = ?", Integer.class, key.id()))
                .isEqualTo(2);
        assertThat(jdbc.queryForObject("SELECT balance_micros FROM api_keys WHERE id = ?", Long.class, key.id()))
                .isEqualTo(1_000_000L - 100 - 30);
    }

    @Test
    void theSameNewRecordTwiceInOneBatchIsWrittenOnce() {
        // 改之前：两条都是"数据库里没有的"，一起插入撞唯一索引，整个事务回滚；撞唯一索引又被当成可以重试，
        // 结果同一批永远写不进去（实测重试三次，记录数一直是 0）
        ApiKeyService.CreatedKey key = apiKeyService.create(
                new ApiKeyService.KeySpec("dup-in-batch", null, null, null, 1_000_000L));
        UsageRecord bill = record(key.id(), 100);
        UsageRecord other = record(key.id(), 30);

        assertThat(repository.saveBatch(List.of(bill, bill, other))).isEqualTo(2);

        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM usage_logs WHERE key_id = ?", Integer.class, key.id()))
                .isEqualTo(2);
        assertThat(jdbc.queryForObject("SELECT balance_micros FROM api_keys WHERE id = ?", Long.class, key.id()))
                .isEqualTo(1_000_000L - 100 - 30);
    }

    @Test
    void copiesOfOneRequestThatDisagreeOnTheChargeAreRefusedWithoutWritingAnything() {
        ApiKeyService.CreatedKey key = apiKeyService.create(
                new ApiKeyService.KeySpec("dup-conflict", null, null, null, 1_000_000L));
        UsageRecord bill = record(key.id(), 100);
        UsageRecord sameIdDifferentCost = new UsageRecord(bill.requestId(), key.id(), true, "gpt-test", "stub-openai",
                false, 200, "OK", 3, 1, false, 999, 100, 400, LocalDateTime.now());

        assertThatThrownBy(() -> repository.saveBatch(List.of(bill, sameIdDifferentCost, record(key.id(), 30))))
                .isInstanceOf(UsageLogRepository.ConflictingDuplicateException.class)
                .hasMessageContaining(bill.requestId());
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM usage_logs WHERE key_id = ?", Integer.class, key.id()))
                .isZero();
    }

    @Test
    void dedupeKeepsTheFirstCopyAndCollectsEveryConflictingOne() {
        UsageRecord a = record(1, 10);
        UsageRecord b = record(1, 20);
        UsageRecord aOtherKey = new UsageRecord(a.requestId(), 2, true, "gpt-test", "stub-openai", false, 200,
                "OK", 3, 1, false, 10, 100, 400, LocalDateTime.now());
        assertThat(UsageLogRepository.dedupe(List.of(a, b)).kept()).containsExactly(a, b);
        assertThat(UsageLogRepository.dedupe(List.of(a, b, a)).kept()).containsExactly(a, b);
        UsageLogRepository.Deduped conflict = UsageLogRepository.dedupe(List.of(a, b, aOtherKey));
        assertThat(conflict.kept()).containsExactly(b);
        assertThat(conflict.conflicts()).containsExactly(a, aOtherKey);
    }

    private static UsageRecord record(long keyId, long costMicros) {
        return new UsageRecord(UUID.randomUUID().toString(), keyId, true, "gpt-test", "stub-openai", false, 200,
                "OK", 3, 1, false, costMicros, 100, 400, LocalDateTime.now());
    }
}
