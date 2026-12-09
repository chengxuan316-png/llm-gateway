package com.sean.llm_gateway.resilience;

import java.util.Comparator;
import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import com.sean.llm_gateway.config.GatewayProperties;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.github.resilience4j.micrometer.tagged.TaggedCircuitBreakerMetrics;
import io.micrometer.core.instrument.MeterRegistry;

/**
 * 每个上游 provider 一个熔断器。
 *
 * 熔断器三种状态：
 * - CLOSED（正常）：请求照常发，统计最近 N 次调用的失败率
 * - OPEN（熔断）：失败率超过阈值后进入。直接跳过这个上游，不再发请求，避免每个请求都白等一次超时，
 *   也给上游喘息的时间
 * - HALF_OPEN（半开）：熔断一段时间后，放少量试探请求。成功就恢复 CLOSED，失败就回到 OPEN
 */
@Component
public class UpstreamHealth {

    private static final Logger log = LoggerFactory.getLogger(UpstreamHealth.class);

    private final CircuitBreakerRegistry registry;

    public UpstreamHealth(GatewayProperties properties, MeterRegistry meters) {
        GatewayProperties.CircuitBreaker c = properties.circuitBreaker();
        this.registry = CircuitBreakerRegistry.of(CircuitBreakerConfig.custom()
                .slidingWindowType(CircuitBreakerConfig.SlidingWindowType.COUNT_BASED)
                .slidingWindowSize(c.slidingWindowSize())
                .minimumNumberOfCalls(c.minimumNumberOfCalls())
                .failureRateThreshold(c.failureRateThreshold())
                .waitDurationInOpenState(c.waitInOpenState())
                .permittedNumberOfCallsInHalfOpenState(c.permittedCallsInHalfOpenState())
                .automaticTransitionFromOpenToHalfOpenEnabled(false) // 有请求来时才检查是否该进入半开，不需要后台线程
                .build());
        // 熔断器状态、失败率等指标自动暴露给 Prometheus（resilience4j_circuitbreaker_state 等）
        TaggedCircuitBreakerMetrics.ofCircuitBreakerRegistry(registry).bindTo(meters);
        // 每个新建的熔断器都挂上状态变化日志：线上排查时能看到某个上游什么时候熔断、什么时候恢复
        registry.getEventPublisher().onEntryAdded(added -> {
            CircuitBreaker breaker = added.getAddedEntry();
            breaker.getEventPublisher().onStateTransition(event ->
                    log.warn("circuit breaker for upstream '{}': {}", breaker.getName(), event.getStateTransition()));
        });
    }

    /** 第一次用到某个上游时自动创建它的熔断器。 */
    public CircuitBreaker breaker(String provider) {
        return registry.circuitBreaker(provider);
    }

    public record Status(String provider, String state, float failureRate, int bufferedCalls, int failedCalls) {
    }

    public List<Status> statuses() {
        return registry.getAllCircuitBreakers().stream()
                .sorted(Comparator.comparing(CircuitBreaker::getName))
                .map(b -> new Status(b.getName(), b.getState().name(), b.getMetrics().getFailureRate(),
                        b.getMetrics().getNumberOfBufferedCalls(), b.getMetrics().getNumberOfFailedCalls()))
                .toList();
    }

    /** 人工确认上游已经恢复时，可以手动重置，不用等熔断时间过去。 */
    public boolean reset(String provider) {
        return registry.find(provider).map(breaker -> {
            breaker.reset();
            return true;
        }).orElse(false);
    }

    public void resetAll() {
        registry.getAllCircuitBreakers().forEach(CircuitBreaker::reset);
    }
}
