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
            100_000, 3, Duration.ofSeconds(30), Duration.ofHours(1), Duration.ofMinutes(2));
    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    private final DegradedLimiter limiter = new DegradedLimiter(config, cluster, meters, now::get);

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
        // 预算是整个窗口的，换了一分钟也不重置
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
    void flappingRedisDoesNotRefillTheEmergencyBudget() {
        // 改之前：Redis 每恢复一次，预算清零。断 1 秒、好 1 秒地抖 10 次，就能花 10 份预算
        when(cluster.instances()).thenReturn(1);
        ApiKeyInfo key = key(1_000, null, true, null);
        long spent = 0;
        for (int flap = 0; flap < 10; flap++) {
            for (int i = 0; i < 5; i++) {
                if (limiter.admit(key, admission(key), 1, 20_000) instanceof QuotaService.Allowed) {
                    spent += 20_000;
                }
            }
            now.addAndGet(1_000);
            limiter.redisHealthy();
            now.addAndGet(1_000);
        }
        assertThat(spent).as("one budget for the whole hour").isEqualTo(100_000);
        assertThat(meters.counter("gateway.quota.degraded.episodes").count())
                .as("blips within the recovery period are one outage").isEqualTo(1);
    }

    @Test
    void aFlappingOutageStillCountsAsLongAndPausesMeteredKeys() {
        // 每次只断几秒、中间好几秒：恢复要连续 30 秒没出错，所以计时不清零，30 秒后照样暂停计费请求
        when(cluster.instances()).thenReturn(1);
        ApiKeyInfo key = key(1_000, null, true, null);
        assertThat(limiter.admit(key, admission(key), 1, 1)).isInstanceOf(QuotaService.Allowed.class);
        for (int i = 0; i < 4; i++) {
            now.addAndGet(5_000);
            limiter.redisHealthy();
            now.addAndGet(5_000);
            limiter.admit(key, admission(key), 1, 1);
        }
        now.addAndGet(1_000); // 第一次失败之后 41 秒
        assertThat(limiter.admit(key, admission(key), 1, 1))
                .isEqualTo(new QuotaService.Rejected(QuotaService.Reason.UNAVAILABLE, 0, 5_000));
    }

    @Test
    void frequentShortOutagesAddUpWithinTheWindow() {
        // 每次断 20 秒（不到 30 秒的长故障门槛）、之后好 40 秒（真的恢复了）：一小时里累计超过 2 分钟也暂停
        when(cluster.instances()).thenReturn(1);
        ApiKeyInfo key = key(1_000, null, true, null);
        QuotaService.Decision last = null;
        for (int outage = 0; outage < 8 && !(last instanceof QuotaService.Rejected); outage++) {
            for (int s = 0; s <= 20; s += 5) {
                last = limiter.admit(key, admission(key), 1, 1);
                now.addAndGet(5_000);
            }
            limiter.redisHealthy();
            now.addAndGet(35_000);
            limiter.redisHealthy();
        }
        assertThat(last).isEqualTo(new QuotaService.Rejected(QuotaService.Reason.UNAVAILABLE, 0, 5_000));
        assertThat(meters.counter("gateway.quota.degraded.episodes").count()).isGreaterThan(5);
        assertThat(meters.counter("gateway.quota.degraded.time").count()).isGreaterThanOrEqualTo(100);
    }

    @Test
    void aQuietGapWithoutAnySuccessIsNotARecovery() {
        // 一分钟没有请求，不代表 Redis 好了：没看到过成功（请求或心跳）就还是同一次故障
        when(cluster.instances()).thenReturn(1);
        ApiKeyInfo key = key(1_000, null, true, null);
        limiter.admit(key, admission(key), 1, 1);
        now.addAndGet(60_000);
        assertThat(limiter.admit(key, admission(key), 1, 1)).isInstanceOf(QuotaService.Rejected.class);
    }

    @Test
    void aFailedHeartbeatRestartsTheRecoveryClock() {
        when(cluster.instances()).thenReturn(1);
        ApiKeyInfo key = key(1_000, null, true, null);
        limiter.admit(key, admission(key), 1, 1);
        limiter.redisHealthy();
        now.addAndGet(20_000);
        limiter.redisFailed(); // 心跳失败
        now.addAndGet(15_000);
        limiter.redisHealthy();
        assertThat(limiter.degraded()).as("only 15s healthy since the last failure").isTrue();
    }

    @Test
    void afterARealRecoveryTheOutageClockStartsOverButTheBudgetDoesNot() {
        when(cluster.instances()).thenReturn(1);
        ApiKeyInfo key = key(1_000, null, true, null);
        for (int i = 0; i < 5; i++) {
            limiter.admit(key, admission(key), 1, 20_000); // 用完预算
        }
        limiter.redisHealthy(); // 心跳或者请求看到 Redis 好了
        now.addAndGet(31_000);
        limiter.redisHealthy(); // 连续 31 秒没出错：真的恢复了
        assertThat(limiter.degraded()).isFalse();
        // 新的一次故障：长故障的计时从头开始（不计费的 key 照常放行），但同一小时里预算不再给
        ApiKeyInfo free = key(1_000, null, false, null);
        assertThat(limiter.admit(free, admission(free), 1, 0)).isInstanceOf(QuotaService.Allowed.class);
        assertThat(limiter.admit(key, admission(key), 1, 20_000)).isInstanceOf(QuotaService.Rejected.class);
        // 下一个小时：新的一份预算
        limiter.redisHealthy();
        now.addAndGet(Duration.ofHours(1).toMillis());
        limiter.redisHealthy();
        assertThat(limiter.admit(key, admission(key), 1, 20_000)).isInstanceOf(QuotaService.Allowed.class);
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
