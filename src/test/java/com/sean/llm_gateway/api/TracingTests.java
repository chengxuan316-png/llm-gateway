package com.sean.llm_gateway.api;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.micrometer.tracing.test.autoconfigure.AutoConfigureTracing;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;

import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;

/**
 * 网关的 span 接在调用方的 trace 下面，并把 trace 带给上游：一次用户操作的所有步骤能出现在同一条 trace 里。
 */
@AutoConfigureTracing
@Import(TracingTests.CollectSpans.class)
class TracingTests extends GatewayTestSupport {

    private static final String TRACE = "4bf92f3577b34da6a3ce929d0e0e4736";
    private static final String CALLER_SPAN = "00f067aa0ba902b7";

    @TestConfiguration
    static class CollectSpans {
        @Bean
        InMemorySpanExporter inMemorySpanExporter() {
            return InMemorySpanExporter.create();
        }
    }

    @Autowired
    InMemorySpanExporter spans;

    @Autowired
    SdkTracerProvider tracerProvider;

    @BeforeEach
    void clearSpans() {
        tracerProvider.forceFlush().join(5, java.util.concurrent.TimeUnit.SECONDS);
        spans.reset();
    }

    @Test
    void gatewaySpansJoinTheCallersTraceAndTheTraceReachesTheUpstream() throws Exception {
        HttpResponse<String> response = traced("{\"model\":\"gpt-test\",\"messages\":[]}");
        assertThat(response.statusCode()).isEqualTo(200);

        List<SpanData> trace = finishedSpans();
        assertThat(trace).isNotEmpty().allSatisfy(span -> assertThat(span.getTraceId()).isEqualTo(TRACE));
        SpanData root = trace.stream().filter(s -> CALLER_SPAN.equals(s.getParentSpanId())).findFirst().orElseThrow();
        assertThat(root.getAttributes().asMap().toString())
                .contains(response.headers().firstValue("X-Request-Id").orElseThrow())  // 按请求 ID 能搜到
                .contains("gateway.outcome=OK", "gateway.client=travel-web");

        Map<String, SpanData> byName = trace.stream().collect(Collectors.toMap(SpanData::getName, s -> s, (a, b) -> a));
        assertThat(byName).containsKeys("gateway.auth", "gateway.quota.admit", "gateway.upstream.attempt",
                "gateway.relay", "gateway.settle");
        SpanData attempt = byName.get("gateway.upstream.attempt");
        assertThat(attempt.getParentSpanId()).isEqualTo(root.getSpanId());
        // 准入脚本的 Redis 调用挂在准入下面，而不是挂到请求根上：时间算在谁头上要对
        SpanData admit = byName.get("gateway.quota.admit");
        assertThat(trace).anySatisfy(span -> assertThat(span.getParentSpanId()).isEqualTo(admit.getSpanId()));

        // 上游收到的 traceparent：同一个 trace，父 span 是这次尝试
        String traceparent = upstream.lastHeaders.getFirst("traceparent");
        assertThat(traceparent).startsWith("00-" + TRACE + "-" + attempt.getSpanId());
    }

    @Test
    void eachUpstreamAttemptIsItsOwnSpan() throws Exception {
        upstream.status = 503; // 主上游失败，切到备用

        HttpResponse<String> response = traced("{\"model\":\"ha-test\",\"messages\":[]}");
        assertThat(response.statusCode()).isEqualTo(200);

        List<SpanData> attempts = finishedSpans().stream()
                .filter(s -> s.getName().equals("gateway.upstream.attempt"))
                .sorted(java.util.Comparator.comparing(SpanData::getStartEpochNanos)).toList();
        assertThat(attempts).hasSize(2);
        assertThat(attempts.get(0).getAttributes().asMap().toString()).contains("result=retryable_status", "stub-openai");
        assertThat(attempts.get(1).getAttributes().asMap().toString()).contains("result=selected", "stub-backup");
        assertThat(attempts.get(0).getParentSpanId()).isEqualTo(attempts.get(1).getParentSpanId()); // 并列在同一个请求下
    }

    @Test
    void aStreamShowsTheWaitForItsFirstEvent() throws Exception {
        upstream.eventIntervalMs = 100;

        traced("{\"model\":\"gpt-test\",\"stream\":true,\"messages\":[]}");

        List<SpanData> trace = finishedSpans();
        SpanData attempt = trace.stream().filter(s -> s.getName().equals("gateway.upstream.attempt")).findFirst().orElseThrow();
        SpanData firstEvent = trace.stream().filter(s -> s.getName().equals("gateway.upstream.first_event")).findFirst().orElseThrow();
        assertThat(firstEvent.getParentSpanId()).isEqualTo(attempt.getSpanId());
        assertThat(firstEvent.getAttributes().asMap().toString()).contains("result=output");
        long waitedMs = (firstEvent.getEndEpochNanos() - firstEvent.getStartEpochNanos()) / 1_000_000;
        assertThat(waitedMs).isGreaterThanOrEqualTo(90); // 上游第一个字前等了 100ms，span 如实记下
    }

    private HttpResponse<String> traced(String body) throws Exception {
        return client.send(HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/v1/chat/completions"))
                        .header("Content-Type", "application/json")
                        .header("Authorization", "Bearer " + apiKey)
                        .header("X-Gateway-Client", "travel-web")
                        .header("traceparent", "00-" + TRACE + "-" + CALLER_SPAN + "-01")
                        .POST(HttpRequest.BodyPublishers.ofString(body)).build(),
                HttpResponse.BodyHandlers.ofString());
    }

    private List<SpanData> finishedSpans() throws InterruptedException {
        // 根 span 在响应写完之后才结束：等它出现
        long deadline = System.currentTimeMillis() + 5_000;
        while (true) {
            tracerProvider.forceFlush().join(5, java.util.concurrent.TimeUnit.SECONDS);
            List<SpanData> done = spans.getFinishedSpanItems().stream()
                    .filter(s -> s.getTraceId().equals(TRACE)).toList();
            if (done.stream().anyMatch(s -> CALLER_SPAN.equals(s.getParentSpanId())) || System.currentTimeMillis() > deadline) {
                return done;
            }
            Thread.sleep(50);
        }
    }
}
