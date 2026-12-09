package com.sean.llm_gateway.provider;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.random.RandomGenerator;

/**
 * 一个对外模型的所有候选上游，以及本次请求按什么顺序尝试它们。
 */
public record RoutePlan(String alias, List<WeightedRoute> targets) {

    public record WeightedRoute(ResolvedRoute route, int weight) {
    }

    /**
     * 尝试顺序：先在权重大于 0 的上游里按权重随机挑一个作为首选（加权随机：权重 3:1 就是 75% / 25% 的流量），
     * 其余的按权重从高到低排在后面作为备用。权重为 0 的上游平时不接流量，只在前面的都失败时才用。
     */
    public List<ResolvedRoute> attemptOrder(RandomGenerator random) {
        List<WeightedRoute> remaining = new ArrayList<>(targets);
        List<ResolvedRoute> order = new ArrayList<>(targets.size());

        int totalWeight = remaining.stream().mapToInt(WeightedRoute::weight).sum();
        if (totalWeight > 0) {
            int pick = random.nextInt(totalWeight);
            for (WeightedRoute target : remaining) {
                pick -= target.weight();
                if (pick < 0) {
                    order.add(target.route());
                    remaining.remove(target);
                    break;
                }
            }
        }
        remaining.stream()
                .sorted(Comparator.comparingInt(WeightedRoute::weight).reversed())
                .forEach(target -> order.add(target.route()));
        return order;
    }
}
