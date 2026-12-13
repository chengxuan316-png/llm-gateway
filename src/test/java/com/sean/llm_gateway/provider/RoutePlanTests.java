package com.sean.llm_gateway.provider;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.util.List;
import java.util.Random;

import org.junit.jupiter.api.Test;

class RoutePlanTests {

    private static RoutePlan.WeightedRoute target(String provider, int weight) {
        return new RoutePlan.WeightedRoute(
                new ResolvedRoute("m", "m", provider, null, null, BigDecimal.ZERO, BigDecimal.ZERO), weight);
    }

    @Test
    void trafficIsSplitByWeight() {
        RoutePlan plan = new RoutePlan("m", List.of(target("a", 3), target("b", 1), target("backup", 0)));
        Random random = new Random(42); // 固定种子，结果可复现

        int a = 0;
        for (int i = 0; i < 10_000; i++) {
            List<ResolvedRoute> order = plan.attemptOrder(random);
            assertThat(order).hasSize(3);
            assertThat(order.get(0).providerName()).isNotEqualTo("backup"); // 权重 0 永远不做首选
            assertThat(order.get(2).providerName()).isEqualTo("backup");    // 备用永远排最后
            if (order.get(0).providerName().equals("a")) {
                a++;
            }
        }
        assertThat(a / 10_000.0).isBetween(0.73, 0.77); // 3:1 → 约 75%
    }

    @Test
    void theLatencyStrategyPrefersTheFastestButStillExplores() {
        UpstreamLatency latency = new UpstreamLatency();
        RoutePlan plan = new RoutePlan("m", List.of(target("slow", 1), target("fast", 1), target("backup", 0)),
                RoutePlan.Strategy.LATENCY);
        latency.record(plan.targets().get(0).route(), 900);
        latency.record(plan.targets().get(1).route(), 100);
        latency.record(plan.targets().get(2).route(), 10); // 备用再快也不做首选
        Random random = new Random(7);
        int fast = 0;
        for (int i = 0; i < 10_000; i++) {
            List<ResolvedRoute> order = plan.attemptOrder(random, latency);
            assertThat(order.get(2).providerName()).isEqualTo("backup");
            if (order.get(0).providerName().equals("fast")) {
                fast++;
            }
        }
        // 90% 挑最快的，10% 按权重 1:1 随机（其中一半也是 fast）→ 约 95%
        assertThat(fast / 10_000.0).isBetween(0.93, 0.97);
    }

    @Test
    void anUpstreamWithoutDataIsTriedFirstAndFailuresPushItBack() {
        UpstreamLatency latency = new UpstreamLatency();
        RoutePlan plan = new RoutePlan("m", List.of(target("known", 1), target("new", 1)), RoutePlan.Strategy.LATENCY);
        latency.record(plan.targets().get(0).route(), 300);
        Random random = new Random(1);
        assertThat(plan.attemptOrder(new Random(3) {
            @Override
            public double nextDouble() {
                return 0.99; // 不探索
            }
        }, latency).get(0).providerName()).isEqualTo("new");
        latency.recordFailure(plan.targets().get(1).route());
        assertThat(latency.millis(plan.targets().get(1).route())).isGreaterThanOrEqualTo(UpstreamLatency.PENALTY_MILLIS);
        assertThat(plan.attemptOrder(random, latency).get(0).providerName()).isIn("known", "new");
        int known = 0;
        for (int i = 0; i < 1_000; i++) {
            if (plan.attemptOrder(random, latency).get(0).providerName().equals("known")) {
                known++;
            }
        }
        assertThat(known).isGreaterThan(900);
    }
}
