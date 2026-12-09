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
}
