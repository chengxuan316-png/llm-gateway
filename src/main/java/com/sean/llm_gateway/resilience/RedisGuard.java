package com.sean.llm_gateway.resilience;

import java.time.Duration;
import java.util.function.Supplier;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;

/**
 * Redis 的熔断器。所有 Redis 调用都包在这里面。
 *
 * 解决的问题（P1 遗留）：Redis 挂了时，每次调用都要等 200ms 超时才降级，一个请求读写好几次就多等几百毫秒。
 * 熔断后直接抛 CallNotPermittedException，调用方现有的降级逻辑会立刻接住它，不再等超时；
 * 每 10 秒放几个试探请求，Redis 恢复后自动回到正常状态。
 */
@Component
public class RedisGuard {

    private static final Logger log = LoggerFactory.getLogger(RedisGuard.class);

    private final CircuitBreaker breaker;

    public RedisGuard() {
        this(CircuitBreakerConfig.custom()
                .slidingWindowSize(10)
                .minimumNumberOfCalls(5)
                .failureRateThreshold(50)
                .waitDurationInOpenState(Duration.ofSeconds(10))
                .permittedNumberOfCallsInHalfOpenState(2)
                .build());
    }

    /** 测试时可以传入更小的参数。 */
    public RedisGuard(CircuitBreakerConfig config) {
        this.breaker = CircuitBreaker.of("redis", config);
        breaker.getEventPublisher().onStateTransition(event ->
                log.warn("redis circuit breaker: {}", event.getStateTransition()));
    }

    /**
     * 执行一次 Redis 调用。熔断时直接抛 CallNotPermittedException（RuntimeException），
     * Redis 本身报错时原样抛出，并计入失败率。
     */
    public <T> T call(Supplier<T> redisCall) {
        return breaker.executeSupplier(redisCall);
    }

    public void run(Runnable redisCall) {
        breaker.executeRunnable(redisCall);
    }

    public String state() {
        return breaker.getState().name();
    }
}
