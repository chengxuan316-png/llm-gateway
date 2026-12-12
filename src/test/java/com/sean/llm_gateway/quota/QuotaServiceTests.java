package com.sean.llm_gateway.quota;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.util.concurrent.ThreadLocalRandom;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;

import com.sean.llm_gateway.TestcontainersConfiguration;
import com.sean.llm_gateway.auth.ApiKeyInfo;
import com.sean.llm_gateway.auth.ApiKeyService;
import com.sean.llm_gateway.provider.ResolvedRoute;

/**
 * 直接测 QuotaService 和 Lua 脚本，跑在真实 Redis 上。
 * 时间作为参数传入，所以能精确控制"现在处于窗口的哪个位置"，验证滑动窗口的加权计算。
 */
@SpringBootTest
@Import(TestcontainersConfiguration.class)
class QuotaServiceTests {

    private static final long MINUTE = 60_000;

    @Autowired
    QuotaService quota;

    @Autowired
    ApiKeyService apiKeyService;

    /** 单价：输入 1 微美元/token，输出 2 微美元/token */
    private final ResolvedRoute route =
            new ResolvedRoute("m", "m", "p", null, null, BigDecimal.ONE, BigDecimal.valueOf(2));

    private static ApiKeyInfo key(Integer rpm, Integer tpm) {
        long id = ThreadLocalRandom.current().nextLong(1_000_000, Long.MAX_VALUE / 2); // 避免测试之间计数器互相影响
        return new ApiKeyInfo(id, "t", "ACTIVE", null, rpm, tpm, false);
    }

    @Test
    void slidingWindowWeighsThePreviousWindow() {
        ApiKeyInfo key = key(10, null);
        long windowStart = 1_000_000 * MINUTE;

        // 窗口开始 1 秒：10 个放行，第 11 个被拒。
        // 建议 65 秒后重试，不是窗口剩下的 59 秒：59 秒后这 10 个变成"上一窗口"，仍按 100% 计入，照样被拒；
        // 要等到下一窗口过了 6 秒，它们只按 90% 计入（9 个），再来一个才不超过 10
        for (int i = 0; i < 10; i++) {
            assertThat(quota.admit(key, route, 1, 1, windowStart + 1_000)).isInstanceOf(QuotaService.Allowed.class);
        }
        QuotaService.Decision rejected = quota.admit(key, route, 1, 1, windowStart + 1_000);
        assertThat(rejected).isEqualTo(new QuotaService.Rejected(QuotaService.Reason.REQUESTS, 10, 65_000));
        assertThat(quota.admit(key, route, 1, 1, windowStart + 60_000)).isInstanceOf(QuotaService.Rejected.class);

        // 下一个窗口过了一半：上一窗口的 10 个按 50% 计入，还剩 5 个名额。
        // 固定窗口算法这里会直接放行 10 个，造成窗口交界处短时间内放进 20 个请求
        long halfwayNext = windowStart + MINUTE + 30_000;
        for (int i = 0; i < 5; i++) {
            assertThat(quota.admit(key, route, 1, 1, halfwayNext)).isInstanceOf(QuotaService.Allowed.class);
        }
        assertThat(quota.admit(key, route, 1, 1, halfwayNext)).isInstanceOf(QuotaService.Rejected.class);
    }

    @Test
    void theSuggestedRetryIsTheEarliestMomentTheRequestWouldPass() {
        // 随机构造上一窗口、当前窗口的用量和当前时刻，每次都检查：
        // 照建议的时间重试一定能过，早 1 秒一定不能过（假设期间没有别的请求）
        java.util.Random random = new java.util.Random(42);
        int checked = 0;
        for (int round = 0; round < 50; round++) {
            ApiKeyInfo key = key(20, null);
            long windowStart = (4_000_000L + round * 10) * MINUTE;
            int previous = random.nextInt(31);
            for (int i = 0; i < previous; i++) {
                quota.admit(key, route, 1, 1, windowStart - MINUTE + random.nextInt(60_000));
            }
            long now = windowStart + random.nextInt(60_000);
            for (int i = 0; i < 40; i++) {
                if (quota.admit(key, route, 1, 1, now) instanceof QuotaService.Rejected) {
                    break; // 把当前窗口打满到被拒为止
                }
            }
            QuotaService.Rejected rejected = (QuotaService.Rejected) quota.admit(key, route, 1, 1, now);
            long retry = rejected.retryAfterMs();
            assertThat(retry).as("round %d", round).isPositive();
            if (retry >= 1_000) {
                assertThat(quota.admit(key, route, 1, 1, now + retry - 1_000))
                        .as("round %d: one second early", round).isInstanceOf(QuotaService.Rejected.class);
            }
            assertThat(quota.admit(key, route, 1, 1, now + retry))
                    .as("round %d: at the suggested time (%d ms)", round, retry).isInstanceOf(QuotaService.Allowed.class);
            checked++;
        }
        assertThat(checked).isEqualTo(50);
    }

    @Test
    void whenBothLimitsAreHitTheWaitCoversBoth() {
        // RPM 和 TPM 同时超限：倒计时要等到两项都恢复，不能只看先检查的 RPM
        java.util.Random random = new java.util.Random(7);
        for (int round = 0; round < 50; round++) {
            ApiKeyInfo key = key(10, 1000);
            long windowStart = (6_000_000L + round * 10) * MINUTE;
            int previous = random.nextInt(16);
            int tokensEach = 50 + random.nextInt(100);
            for (int i = 0; i < previous; i++) {
                quota.admit(key, route, 0, tokensEach, windowStart - MINUTE + random.nextInt(60_000));
            }
            long now = windowStart + random.nextInt(60_000);
            int need = 100 + random.nextInt(300);
            for (int i = 0; i < 20; i++) {
                if (quota.admit(key, route, 0, need, now) instanceof QuotaService.Rejected) {
                    break;
                }
            }
            QuotaService.Rejected rejected = (QuotaService.Rejected) quota.admit(key, route, 0, need, now);
            long retry = rejected.retryAfterMs();
            assertThat(retry).as("round %d", round).isPositive();
            if (retry >= 1_000) {
                assertThat(quota.admit(key, route, 0, need, now + retry - 1_000))
                        .as("round %d: one second early", round).isInstanceOf(QuotaService.Rejected.class);
            }
            assertThat(quota.admit(key, route, 0, need, now + retry))
                    .as("round %d: at %d ms (%s)", round, retry, rejected.reason())
                    .isInstanceOf(QuotaService.Allowed.class);
        }
    }

    @Test
    void aRequestBiggerThanTheLimitIsToldItCanNeverPass() {
        ApiKeyInfo key = key(null, 1000);
        QuotaService.Decision decision = quota.admit(key, route, 100, 2000, 5_000_000 * MINUTE);
        assertThat(decision).isEqualTo(new QuotaService.Rejected(QuotaService.Reason.TOKENS, 1000, -1));
    }

    @Test
    void tokensReservedAtAdmissionAreReturnedOnSettle() {
        ApiKeyInfo key = key(null, 1000);
        long now = 2_000_000 * MINUTE;

        // 预占 600（100 输入 + 500 max_tokens）
        var first = (QuotaService.Allowed) quota.admit(key, route, 100, 500, now);
        // 再要 600 就超过 1000 了
        assertThat(quota.admit(key, route, 100, 500, now)).isInstanceOf(QuotaService.Rejected.class);

        // 第一个请求实际只用了 100 个 token：退回 500，现在只占 100
        quota.settle(first, 100, 0);
        assertThat(quota.admit(key, route, 100, 500, now)).isInstanceOf(QuotaService.Allowed.class);
    }

    @Test
    void balanceIsPreDeductedAndRefunded() {
        long id = apiKeyService.create(new ApiKeyService.KeySpec("bal", null, null, null, 300L)).id();
        ApiKeyInfo key = new ApiKeyInfo(id, "bal", "ACTIVE", null, null, null, true);
        long now = 3_000_000 * MINUTE;

        // 预估费用 = 10×1 + 100×2 = 210，余额 300 → 放行，剩 90
        var first = (QuotaService.Allowed) quota.admit(key, route, 10, 100, now);
        // 再来一个要 210，余额只剩 90 → 拒绝，并报告当前余额
        assertThat(quota.admit(key, route, 10, 100, now))
                .isEqualTo(new QuotaService.Rejected(QuotaService.Reason.BALANCE, 90, 0));

        // 第一个实际只花了 50：退回 160，余额变成 250，又能放行
        quota.settle(first, 30, 50);
        assertThat(quota.admit(key, route, 10, 100, now)).isInstanceOf(QuotaService.Allowed.class);
    }

    @Test
    void aTopUpWhileRequestsAreInFlightDoesNotRefundTheirReservationsTwice() {
        long id = apiKeyService.create(new ApiKeyService.KeySpec("topup", null, null, null, 1_000L)).id();
        ApiKeyInfo key = new ApiKeyInfo(id, "topup", "ACTIVE", null, null, null, true);
        long now = 3_100_000 * MINUTE;

        // 一个请求在途：Redis 余额 1000 预扣 210，剩 790
        var inFlight = (QuotaService.Allowed) quota.admit(key, route, 10, 100, now);
        var released = (QuotaService.Allowed) quota.admit(key, route, 10, 100, now);

        // 充值 500：数据库 1500，Redis 余额被删掉，下一个请求从数据库重新加载。
        // 加载的 1500 里没有扣过前两个请求的预扣
        apiKeyService.topUp(id, 500);
        var next = (QuotaService.Allowed) quota.admit(key, route, 10, 100, now);

        // 在途请求结算（实际 50），另一个请求的预扣过期被退回，新请求结算（实际 50）
        quota.settle(inFlight, 30, 50);
        quota.releaseExpired(now + 16 * MINUTE);
        quota.settle(next, 30, 50);

        // 正确的余额：1500 - 50 - 50 = 1400（被退回预扣的那个请求没有结算，什么都不收）
        assertThat(balance(id)).isEqualTo(1_400L);
        assertThat(released).isNotNull();
    }

    @Autowired
    org.springframework.data.redis.core.StringRedisTemplate redis;

    private long balance(long keyId) {
        return Long.parseLong(redis.opsForValue().get(QuotaService.balanceKey(keyId)));
    }

    @Test
    void unlimitedKeyIsAlwaysAllowed() {
        ApiKeyInfo key = key(null, null);
        for (int i = 0; i < 50; i++) {
            assertThat(quota.admit(key, route, 1000, 1000, 4_000_000 * MINUTE))
                    .isInstanceOf(QuotaService.Allowed.class);
        }
    }
}
