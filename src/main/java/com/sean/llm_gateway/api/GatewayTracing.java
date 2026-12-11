package com.sean.llm_gateway.api;

import java.net.http.HttpRequest;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Component;

import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import io.micrometer.tracing.Span;
import io.micrometer.tracing.TraceContext;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.propagation.Propagator;

/**
 * 网关里的手动埋点：准入、每次上游尝试、等第一个事件、转发、结算各一个 span。
 * 入站请求的根 span 由 Spring MVC 自动建，调用方传了 traceparent 就接在调用方的 trace 下面。
 *
 * 用 Observation 而不是直接用 Tracer 建 span：Redis（Lettuce）这类自带埋点的库认的是“当前 Observation”，
 * 直接用 Tracer 建的 span 它看不见，准入脚本的 Redis 调用就会挂到请求根上，而不是挂在准入下面。
 *
 * 没配追踪（比如单元测试）时退化成什么都不做的实现，调用处不用判空。
 */
@Component
public class GatewayTracing {

    private final ObservationRegistry observations;
    private final Tracer tracer;
    private final Propagator propagator;

    public GatewayTracing(ObjectProvider<ObservationRegistry> observations, ObjectProvider<Tracer> tracer,
                          ObjectProvider<Propagator> propagator) {
        this.observations = observations.getIfAvailable(() -> ObservationRegistry.NOOP);
        this.tracer = tracer.getIfAvailable(() -> Tracer.NOOP);
        this.propagator = propagator.getIfAvailable(() -> Propagator.NOOP);
    }

    /** 当前 span 的子步骤，已开始；调用方负责 end()。 */
    Step start(String name) {
        return new Step(Observation.start(name, observations));
    }

    /** 让这一步成为“当前”：期间建的 span（包括 Redis 等库的）都挂在它下面。 */
    Observation.Scope inScope(Step step) {
        return step.observation.openScope();
    }

    /** 当前的 span（入站请求的根 span 或更深的子 span）；没有时返回什么都不做的 span。 */
    Span current() {
        Span span = tracer.currentSpan();
        return span == null ? Span.NOOP : span;
    }

    /** 把当前 trace 写进发给上游的请求头（W3C traceparent），上游如果也做追踪，它的 span 会接在这次尝试下面。 */
    HttpRequest.Builder inject(HttpRequest.Builder request) {
        TraceContext context = tracer.currentTraceContext().context();
        if (context != null) {
            propagator.inject(context, request, HttpRequest.Builder::setHeader);
        }
        return request;
    }

    /** 一个步骤：结束时成为一个 span。标签不进指标（每个请求都不同），只记在 span 上。 */
    static final class Step {
        private final Observation observation;

        private Step(Observation observation) {
            this.observation = observation;
        }

        Step tag(String key, String value) {
            observation.highCardinalityKeyValue(key, value);
            return this;
        }

        Step error(Throwable error) {
            observation.error(error);
            return this;
        }

        Step event(String name) {
            observation.event(Observation.Event.of(name));
            return this;
        }

        void end() {
            observation.stop();
        }
    }
}
