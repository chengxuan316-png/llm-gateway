package com.sean.llm_gateway.api;

import static org.assertj.core.api.Assertions.assertThat;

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

    private static UsageRecord record(long keyId, long costMicros) {
        return new UsageRecord(UUID.randomUUID().toString(), keyId, true, "gpt-test", "stub-openai", false, 200,
                "OK", 3, 1, false, costMicros, 100, 400, LocalDateTime.now());
    }
}
