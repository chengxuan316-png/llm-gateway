package com.sean.llm_gateway.provider;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import org.springframework.stereotype.Component;

/**
 * 每个"上游 + 上游模型"最近的首字节延迟（指数加权移动平均，EWMA），给 LATENCY 路由策略用。
 *
 * 量的是"选定这个上游之前"的时间：非流式是收到响应头，流式是读到第一个有效事件，正好是客户端感受到的首 token 延迟里
 * 网关能选择的那部分。失败按一个惩罚值记（当前值的 2 倍，至少 penaltyMillis），让失败的上游先排到后面；
 * 熔断器另外管"一直失败"的情况。
 *
 * EWMA 而不是滑动窗口：只存一个数，新数据权重 alpha（0.2：大约最近 10 个请求起主要作用），上游变慢几个请求内就能反映出来。
 */
@Component
public class UpstreamLatency {

    static final double ALPHA = 0.2;
    static final double PENALTY_MILLIS = 10_000;

    private final Map<String, double[]> ewma = new ConcurrentHashMap<>();

    /** 没有数据时返回 0：当作最快，先去试一次才有数据 */
    public double millis(ResolvedRoute route) {
        double[] value = ewma.get(key(route));
        return value == null ? 0 : value[0];
    }

    public void record(ResolvedRoute route, long millis) {
        update(key(route), millis);
    }

    public void recordFailure(ResolvedRoute route) {
        String key = key(route);
        double[] current = ewma.get(key);
        update(key, Math.max(PENALTY_MILLIS, current == null ? 0 : current[0] * 2));
    }

    /** 管理接口展示用 */
    public Map<String, Double> snapshot() {
        Map<String, Double> copy = new java.util.TreeMap<>();
        ewma.forEach((k, v) -> copy.put(k, Math.round(v[0] * 10) / 10.0));
        return copy;
    }

    private void update(String key, double sample) {
        ewma.compute(key, (k, v) -> {
            if (v == null) {
                return new double[] {sample};
            }
            v[0] = ALPHA * sample + (1 - ALPHA) * v[0];
            return v;
        });
    }

    private static String key(ResolvedRoute route) {
        return route.providerName() + "/" + route.upstreamModel();
    }
}
