package com.sean.llm_gateway.quota;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.jupiter.api.Test;

import com.sean.llm_gateway.auth.ApiKeyInfo;
import com.sean.llm_gateway.config.GatewayProperties.Degradation;
import com.sean.llm_gateway.config.GatewayProperties.Degradation.Mode;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

/** Redis 不可用时的三级降级：本地额度按实例数分、应急预算、长时间故障暂停计费请求、按 key 选策略。 */
class DegradedLimiterTests {

    private static final long T0 = 1_000_000 * 60_000L + 1_000; // 某一分钟开始后 1 秒

    private final AtomicLong now = new AtomicLong(T0);
    private final ClusterMembership cluster = mock(ClusterMembership.class);
    private final Degradation config = new Degradation(Mode.LOCAL_FALLBACK, 0.5, 60, Duration.ofSeconds(30),
            100_000, 3);
    private final DegradedLimiter limiter = new DegradedLimiter(config, cluster, new SimpleMeterRegistry(), now::get);

    @Test
    void theLocalRpmIsTheClusterShareDividedByTheInstances() {
        when(cluster.instances()).thenReturn(2);
        ApiKeyInfo key = key(40, null, false, null);
        // 集群在降级期间最多放行 40 × 50% = 20，两个实例各 10
        for (int i = 0; i < 10; i++) {
            assertThat(limiter.admit(key, admission(key), 10, 0)).isInstanceOf(QuotaService.Allowed.class);
        }
        QuotaService.Decision eleventh = limiter.admit(key, admission(key), 10, 0);
        assertThat(eleventh).isEqualTo(new QuotaService.Rejected(QuotaService.Reason.REQUESTS, 10, 59_000));
    }

    @Test
    void moreInstancesMeanASmallerShareEach() {
        when(cluster.instances()).thenReturn(5);
        ApiKeyInfo key = key(40, null, false, null);
        int allowed = 0;
        for (int i = 0; i < 20; i++) {
            if (limiter.admit(key, admission(key), 1, 0) instanceof QuotaService.Allowed) {
                allowed++;
            }
        }
        assertThat(allowed).isEqualTo(4); // 40 × 0.5 / 5
    }

    @Test
    void keysWithoutAnRpmLimitGetTheLocalDefault() {
        when(cluster.instances()).thenReturn(3);
        ApiKeyInfo key = key(null, null, false, null);
        int allowed = 0;
        for (int i = 0; i < 50; i++) {
            if (limiter.admit(key, admission(key), 1, 0) instanceof QuotaService.Allowed) {
                allowed++;
            }
        }
        assertThat(allowed).isEqualTo(10); // 60 × 0.5 / 3
    }

    @Test
    void tokensAreLimitedTooWhenTheKeyHasATpm() {
        when(cluster.instances()).thenReturn(1);
        ApiKeyInfo key = key(null, 1_000, false, null);
        assertThat(limiter.admit(key, admission(key), 400, 0)).isInstanceOf(QuotaService.Allowed.class);
        assertThat(limiter.admit(key, admission(key), 200, 0)).isInstanceOf(QuotaService.Rejected.class); // 本地 500
    }

    @Test
    void theEmergencyBudgetCapsWhatAMeteredKeyCanSpendDuringTheOutage() {
        when(cluster.instances()).thenReturn(2);
        ApiKeyInfo key = key(1_000, null, true, null);
        // 整个集群 100000 微美元，每个实例 50000：两个 20000 的请求可以，第三个不行
        assertThat(limiter.admit(key, admission(key), 1, 20_000)).isInstanceOf(QuotaService.Allowed.class);
        assertThat(limiter.admit(key, admission(key), 1, 20_000)).isInstanceOf(QuotaService.Allowed.class);
        assertThat(limiter.admit(key, admission(key), 1, 20_000))
                .isEqualTo(new QuotaService.Rejected(QuotaService.Reason.UNAVAILABLE, 0, 5_000));
        // 预算是整个故障期间的，换了一分钟也不重置
        now.addAndGet(25_000);
        assertThat(limiter.admit(key, admission(key), 1, 20_000)).isInstanceOf(QuotaService.Rejected.class);
    }

    @Test
    void aLongOutagePausesMeteredKeysButNotUnmeteredOnes() {
        when(cluster.instances()).thenReturn(1);
        ApiKeyInfo paid = key(100, null, true, null);
        ApiKeyInfo free = key(100, null, false, null);
        assertThat(limiter.admit(paid, admission(paid), 1, 10)).isInstanceOf(QuotaService.Allowed.class);
        now.addAndGet(31_000);
        assertThat(limiter.admit(paid, admission(paid), 1, 10))
                .isEqualTo(new QuotaService.Rejected(QuotaService.Reason.UNAVAILABLE, 0, 5_000));
        assertThat(limiter.admit(free, admission(free), 1, 0)).isInstanceOf(QuotaService.Allowed.class);
    }

    @Test
    void eachKeyCanChooseItsOwnPolicy() {
        when(cluster.instances()).thenReturn(1);
        ApiKeyInfo open = key(1, null, true, "FAIL_OPEN");
        ApiKeyInfo closed = key(1_000, null, false, "FAIL_CLOSED");
        for (int i = 0; i < 5; i++) {
            assertThat(limiter.admit(open, admission(open), 1, 999_999)).isInstanceOf(QuotaService.Allowed.class);
        }
        assertThat(limiter.admit(closed, admission(closed), 1, 0))
                .isEqualTo(new QuotaService.Rejected(QuotaService.Reason.UNAVAILABLE, 0, 5_000));
    }

    @Test
    void whenRedisRecoversTheLocalCountersAndBudgetStartOver() {
        when(cluster.instances()).thenReturn(1);
        ApiKeyInfo key = key(4, null, true, null);
        limiter.admit(key, admission(key), 1, 10);
        limiter.admit(key, admission(key), 1, 10);
        assertThat(limiter.admit(key, admission(key), 1, 10)).isInstanceOf(QuotaService.Rejected.class); // 4 × 0.5
        limiter.redisHealthy();
        now.addAndGet(31_000); // 新的一次故障，计时也重新开始
        assertThat(limiter.admit(key, admission(key), 1, 10)).isInstanceOf(QuotaService.Allowed.class);
    }

    @Test
    void theInstanceCountFallsBackToTheConfiguredGuessWhenItWasNeverSeen() {
        ClusterMembership neverConnected = new ClusterMembership(null, null,
                new com.sean.llm_gateway.config.GatewayProperties(null, null, null, null, java.util.Map.of(),
                        java.util.Map.of(), null, null, null, 3, null), new SimpleMeterRegistry());
        assertThat(neverConnected.instances()).isEqualTo(3);
        neverConnected.setLastKnownForTest(7);
        assertThat(neverConnected.instances()).isEqualTo(7);
    }

    private static ApiKeyInfo key(Integer rpm, Integer tpm, boolean metered, String mode) {
        return new ApiKeyInfo(42, "k", "ACTIVE", null, rpm, tpm, metered, mode);
    }

    private static QuotaService.Admission admission(ApiKeyInfo key) {
        return new QuotaService.Admission(key.id(), key.metered(), "tpm", 1, 1, "r");
    }
}
