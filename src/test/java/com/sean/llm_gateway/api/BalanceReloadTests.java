package com.sean.llm_gateway.api;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.CannotAcquireLockException;
import org.springframework.jdbc.core.JdbcTemplate;

import com.sean.llm_gateway.auth.ApiKeyService;
import com.sean.llm_gateway.quota.UsageLogRepository;
import com.sean.llm_gateway.quota.UsageLogRepository.Reload;
import com.sean.llm_gateway.quota.UsageLogRepository.ReloadSnapshot;

/**
 * 余额重建的几条少见路径（真实 MySQL；写 Redis 的那一步换成可控的 loader）：
 * Redis 里的版本更新时换更大的版本重来、两次都不行就整个回滚不占版本号、死锁时重试一次、不计费的 key 不重建。
 */
class BalanceReloadTests extends GatewayTestSupport {

    @Autowired
    UsageLogRepository usage;
    @Autowired
    JdbcTemplate jdbc;

    @Test
    void whenRedisHasSeenANewerVersionTheReloadRetriesFromThere() {
        long keyId = metered();
        List<Long> offered = new ArrayList<>();
        boolean metered = usage.reloadBalance(keyId, snapshot -> {
            offered.add(snapshot.version());
            // 第一次：Redis 说它见过版本 41（一次被数据库回滚的重建留下的），要从 42 起
            return offered.size() == 1 ? Reload.retryFrom(42) : Reload.LOADED;
        });
        assertThat(metered).isTrue();
        assertThat(offered).containsExactly(1L, 42L);
        assertThat(version(keyId)).isEqualTo(42);
    }

    @Test
    void ifEveryAttemptIsStaleNothingIsCommittedAndNoVersionIsUsedUp() {
        long keyId = metered();
        List<Long> offered = new ArrayList<>();
        assertThat(usage.reloadBalance(keyId, snapshot -> {
            offered.add(snapshot.version());
            return Reload.retryFrom(snapshot.version() + 100);
        })).isTrue();
        assertThat(offered).hasSize(2);
        assertThat(version(keyId)).as("rolled back").isZero();
    }

    @Test
    void someoneElseLoadingFirstRollsBackThisAttempt() {
        long keyId = metered();
        assertThat(usage.reloadBalance(keyId, snapshot -> Reload.ALREADY_LOADED)).isTrue();
        assertThat(version(keyId)).isZero();
    }

    @Test
    void aDeadlockIsRetriedOnce() {
        long keyId = metered();
        int[] calls = {0};
        assertThat(usage.reloadBalance(keyId, snapshot -> {
            if (calls[0]++ == 0) {
                throw new CannotAcquireLockException("Deadlock found when trying to get lock");
            }
            return Reload.LOADED;
        })).isTrue();
        assertThat(calls[0]).isEqualTo(2);
        assertThat(version(keyId)).as("the failed attempt was rolled back, so the retry gets version 1").isEqualTo(1);
    }

    @Test
    void anUnmeteredKeyIsNotReloaded() {
        long keyId = apiKeyService.create("reload-free", null).id();
        List<ReloadSnapshot> seen = new ArrayList<>();
        assertThat(usage.reloadBalance(keyId, snapshot -> {
            seen.add(snapshot);
            return Reload.LOADED;
        })).isFalse();
        assertThat(seen).isEmpty();
    }

    private long metered() {
        return apiKeyService.create(new ApiKeyService.KeySpec("reload", null, null, null, 1_000_000L)).id();
    }

    private long version(long keyId) {
        return jdbc.queryForObject("SELECT balance_version FROM api_keys WHERE id = ?", Long.class, keyId);
    }
}
