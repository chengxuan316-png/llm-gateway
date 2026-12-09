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

        // 窗口开始 1 秒：10 个放行，第 11 个被拒，建议 59 秒后重试
        for (int i = 0; i < 10; i++) {
            assertThat(quota.admit(key, route, 1, 1, windowStart + 1_000)).isInstanceOf(QuotaService.Allowed.class);
        }
        QuotaService.Decision rejected = quota.admit(key, route, 1, 1, windowStart + 1_000);
        assertThat(rejected).isEqualTo(new QuotaService.Rejected(QuotaService.Reason.REQUESTS, 10, 59_000));

        // 下一个窗口过了一半：上一窗口的 10 个按 50% 计入，还剩 5 个名额。
        // 固定窗口算法这里会直接放行 10 个，造成窗口交界处短时间内放进 20 个请求
        long halfwayNext = windowStart + MINUTE + 30_000;
        for (int i = 0; i < 5; i++) {
            assertThat(quota.admit(key, route, 1, 1, halfwayNext)).isInstanceOf(QuotaService.Allowed.class);
        }
        assertThat(quota.admit(key, route, 1, 1, halfwayNext)).isInstanceOf(QuotaService.Rejected.class);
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
    void unlimitedKeyIsAlwaysAllowed() {
        ApiKeyInfo key = key(null, null);
        for (int i = 0; i < 50; i++) {
            assertThat(quota.admit(key, route, 1000, 1000, 4_000_000 * MINUTE))
                    .isInstanceOf(QuotaService.Allowed.class);
        }
    }
}
