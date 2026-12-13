package com.sean.llm_gateway.provider;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.random.RandomGenerator;

/**
 * 一个对外模型的所有候选上游，以及本次请求按什么顺序尝试它们。
 *
 * @param strategy 首选怎么挑：WEIGHTED 按权重随机；LATENCY 挑最近延迟最低的（见 {@link UpstreamLatency}）
 */
public record RoutePlan(String alias, List<WeightedRoute> targets, Strategy strategy) {

    public enum Strategy { WEIGHTED, LATENCY }

    /** LATENCY 策略下，这个比例的请求仍按权重随机挑：慢的上游也要有流量，才知道它是不是已经恢复了 */
    static final double EXPLORE = 0.1;

    public record WeightedRoute(ResolvedRoute route, int weight) {
    }

    public RoutePlan(String alias, List<WeightedRoute> targets) {
        this(alias, targets, Strategy.WEIGHTED);
    }

    public RoutePlan {
        strategy = strategy == null ? Strategy.WEIGHTED : strategy;
        targets = List.copyOf(targets);
    }

    public List<ResolvedRoute> attemptOrder(RandomGenerator random) {
        return attemptOrder(random, null);
    }

    /**
     * 尝试顺序：先在权重大于 0 的上游里挑一个首选，其余的排在后面作为备用，权重为 0 的上游平时不接流量，只在前面的都失败时才用。
     *
     * 首选：WEIGHTED 按权重随机（权重 3:1 就是 75% / 25% 的流量）；LATENCY 挑延迟最低的，
     * 还没有测量数据的上游当作最快（先去试一次），另有 10% 的请求按权重随机（探索）。
     * 备用：WEIGHTED 按权重从高到低；LATENCY 按延迟从低到高。
     */
    public List<ResolvedRoute> attemptOrder(RandomGenerator random, UpstreamLatency latency) {
        List<WeightedRoute> remaining = new ArrayList<>(targets);
        List<ResolvedRoute> order = new ArrayList<>(targets.size());
        boolean byLatency = strategy == Strategy.LATENCY && latency != null;

        WeightedRoute first = null;
        if (byLatency && random.nextDouble() >= EXPLORE) {
            first = remaining.stream().filter(t -> t.weight() > 0)
                    .min(Comparator.comparingDouble(t -> latency.millis(t.route()))).orElse(null);
        }
        if (first == null) {
            int totalWeight = remaining.stream().mapToInt(WeightedRoute::weight).sum();
            if (totalWeight > 0) {
                int pick = random.nextInt(totalWeight);
                for (WeightedRoute target : remaining) {
                    pick -= target.weight();
                    if (pick < 0) {
                        first = target;
                        break;
                    }
                }
            }
        }
        if (first != null) {
            order.add(first.route());
            remaining.remove(first);
        }
        Comparator<WeightedRoute> rest = byLatency
                ? Comparator.comparing((WeightedRoute t) -> t.weight() == 0)
                        .thenComparingDouble(t -> latency.millis(t.route()))
                : Comparator.comparingInt(WeightedRoute::weight).reversed();
        remaining.stream().sorted(rest).forEach(target -> order.add(target.route()));
        return order;
    }
}
