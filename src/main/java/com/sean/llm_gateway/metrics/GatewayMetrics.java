package com.sean.llm_gateway.metrics;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

import org.springframework.stereotype.Component;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

/**
 * 网关的业务指标，以 Prometheus 格式暴露在 /actuator/prometheus。
 *
 *   gateway_requests_total{model,provider,stream,outcome,status}   请求数 → 算 QPS、错误率
 *   gateway_request_duration_seconds{model,provider,stream}        总耗时直方图 → 算 P50/P99
 *   gateway_ttft_seconds{model,provider}                            首 token 延迟直方图（只统计流式）
 *   gateway_tokens_total{model,type}                                 token 用量，type = prompt / completion
 *   gateway_cost_micros_total{model}                                 费用
 *   gateway_failovers_total{model}                                   发生了失败切换的请求数
 *   gateway_inflight_requests                                        正在处理的请求数
 *
 * 标签的取值必须是有限集合（这叫"控制基数"）：Prometheus 给每一种标签组合单独存一条时间序列，
 * 如果把 API key、请求 id 或者客户端随便填的模型名放进标签，序列数会无限增长，把 Prometheus 撑爆。
 * 所以这里只用配置里有的模型名，不认识的模型统一记成 "unknown"；按 key 的用量查 usage_logs 表。
 */
@Component
public class GatewayMetrics {

    private final MeterRegistry registry;
    private final AtomicInteger inflight = new AtomicInteger();

    public GatewayMetrics(MeterRegistry registry) {
        this.registry = registry;
        Gauge.builder("gateway.inflight.requests", inflight, AtomicInteger::get)
                .description("Requests currently being processed (streams count until they finish)")
                .register(registry);
    }

    public void requestStarted() {
        inflight.incrementAndGet();
    }

    public void requestFinished() {
        inflight.decrementAndGet();
    }

    /** 一个请求结束时的全部指标。model 必须是配置里的模型名或 "unknown"。 */
    public record Sample(String model, String provider, boolean stream, String outcome, int status,
                         Duration total, Duration ttft, int promptTokens, int completionTokens,
                         long costMicros, boolean failedOver) {
    }

    public void record(Sample s) {
        String stream = String.valueOf(s.stream());
        Counter.builder("gateway.requests")
                .tags("model", s.model(), "provider", s.provider(), "stream", stream,
                        "outcome", s.outcome(), "status", String.valueOf(s.status()))
                .register(registry).increment();
        // publishPercentileHistogram：按桶统计，Prometheus 端用 histogram_quantile 算任意分位数，
        // 而且多个网关实例的直方图可以加在一起再算（客户端算好的分位数是没法跨实例合并的）
        Timer.builder("gateway.request.duration")
                .tags("model", s.model(), "provider", s.provider(), "stream", stream)
                .publishPercentileHistogram()
                .register(registry).record(s.total());
        if (s.ttft() != null) {
            Timer.builder("gateway.ttft")
                    .description("Time to first token of streaming responses")
                    .tags("model", s.model(), "provider", s.provider())
                    .publishPercentileHistogram()
                    .register(registry).record(s.ttft());
        }
        if (s.promptTokens() > 0) {
            Counter.builder("gateway.tokens").tags("model", s.model(), "type", "prompt")
                    .register(registry).increment(s.promptTokens());
        }
        if (s.completionTokens() > 0) {
            Counter.builder("gateway.tokens").tags("model", s.model(), "type", "completion")
                    .register(registry).increment(s.completionTokens());
        }
        if (s.costMicros() > 0) {
            Counter.builder("gateway.cost.micros").tags("model", s.model())
                    .register(registry).increment(s.costMicros());
        }
        if (s.failedOver()) {
            Counter.builder("gateway.failovers").tags("model", s.model()).register(registry).increment();
        }
    }
}
