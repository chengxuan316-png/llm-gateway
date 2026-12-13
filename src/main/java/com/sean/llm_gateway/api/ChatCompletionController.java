package com.sean.llm_gateway.api;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

import com.sean.llm_gateway.auth.ApiKeyAuthFilter;
import com.sean.llm_gateway.auth.ApiKeyInfo;
import com.sean.llm_gateway.config.GatewayProperties;
import com.sean.llm_gateway.metrics.GatewayMetrics;
import com.sean.llm_gateway.provider.InvalidRequestException;
import com.sean.llm_gateway.resilience.Bulkhead;
import com.sean.llm_gateway.provider.ModelRouter;
import com.sean.llm_gateway.provider.ResolvedRoute;
import com.sean.llm_gateway.provider.RoutePlan;
import com.sean.llm_gateway.provider.StreamTranslator;
import com.sean.llm_gateway.provider.TokenCalibration;
import com.sean.llm_gateway.provider.UpstreamLatency;
import com.sean.llm_gateway.quota.Pricing;
import com.sean.llm_gateway.quota.QuotaService;
import com.sean.llm_gateway.quota.TokenEstimates;
import com.sean.llm_gateway.quota.UsageLogWriter;
import com.sean.llm_gateway.quota.UsageRecord;
import com.sean.llm_gateway.quota.UsageSettlement;
import com.sean.llm_gateway.resilience.UpstreamHealth;
import com.sean.llm_gateway.sse.SseEvent;
import com.sean.llm_gateway.sse.SseEventReader;
import com.sean.llm_gateway.upstream.UpstreamClient;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * 对外暴露 OpenAI 兼容的 /v1/chat/completions。
 *
 * 处理流程：解析请求 → 按 model 查路由 → 适配器翻译请求 → 限流和预扣费
 *          → 按权重和熔断状态依次尝试上游（失败切换）→ 适配器翻译响应 → 写回客户端 → 结算、记用量日志。
 * Controller 只负责这个流程本身，厂商格式差异在适配器里，限流计费在 QuotaService 里。
 *
 * 整个方法是同步阻塞的写法：每个请求跑在自己的虚拟线程上，
 * 等上游、写客户端时阻塞都没关系，阻塞期间虚拟线程会让出 carrier。
 */
@RestController
public class ChatCompletionController {

    private static final Logger log = LoggerFactory.getLogger(ChatCompletionController.class);

    private final ModelRouter router;
    private final UpstreamClient upstreamClient;
    private final QuotaService quotaService;
    private final UsageLogWriter usageLogWriter;
    private final JsonMapper jsonMapper;
    private final ErrorResponses errors;
    private final UpstreamHealth upstreamHealth;
    private final GatewayMetrics metrics;
    private final int defaultCompletionTokens;
    private final double estimateShadowRate;
    private final int maxAttempts;

    public ChatCompletionController(ModelRouter router, UpstreamClient upstreamClient, QuotaService quotaService,
                                    UsageLogWriter usageLogWriter, JsonMapper jsonMapper, ErrorResponses errors,
                                    UpstreamHealth upstreamHealth, GatewayMetrics metrics,
                                    GatewayProperties properties, GatewayTracing tracing,
                                    UsageSettlement settlement, Bulkhead bulkhead, UpstreamLatency latency) {
        this.bulkhead = bulkhead;
        this.latency = latency;
        this.tracing = tracing;
        this.settlement = settlement;
        this.router = router;
        this.upstreamClient = upstreamClient;
        this.quotaService = quotaService;
        this.usageLogWriter = usageLogWriter;
        this.jsonMapper = jsonMapper;
        this.errors = errors;
        this.upstreamHealth = upstreamHealth;
        this.metrics = metrics;
        this.defaultCompletionTokens = properties.quota().defaultCompletionTokens();
        this.estimateShadowRate = properties.quota().estimateShadowRate();
        this.maxAttempts = properties.maxAttempts();
        this.firstEventTimeout = properties.firstEventTimeout();
        this.streamIdleTimeout = properties.streamIdleTimeout();
    }

    private final GatewayTracing tracing;
    private final UsageSettlement settlement;
    private final Bulkhead bulkhead;
    private final UpstreamLatency latency;
    private final java.time.Duration firstEventTimeout;
    private final java.time.Duration streamIdleTimeout;

    /** 一次请求的结局，写进日志和用量表，后面接监控时会变成指标的标签。 */
    enum Outcome {
        OK, BAD_REQUEST, RATE_LIMITED, UPSTREAM_ERROR_STATUS, UPSTREAM_UNAVAILABLE, UPSTREAM_TIMEOUT,
        UPSTREAM_BROKEN, UPSTREAM_STALLED, CLIENT_ABORT, INTERNAL_ERROR, BILLING_UNAVAILABLE,
        QUOTA_UNAVAILABLE, OVERLOADED;

        /** 上游是否可能已经产生了输出（需要计费） */
        boolean upstreamMayHaveGenerated() {
            return this == OK || this == CLIENT_ABORT || this == UPSTREAM_BROKEN || this == UPSTREAM_STALLED;
        }
    }

    @PostMapping("/v1/chat/completions")
    public void chatCompletions(HttpServletRequest httpRequest, HttpServletResponse response) throws IOException {
        RequestStats stats = new RequestStats();
        response.setHeader("X-Request-Id", stats.requestId); // 用户报问题时带上它，就能在日志里定位到这个请求
        stats.client = clientLabel(httpRequest.getHeader("X-Gateway-Client"));
        stats.serverSpan = tracing.current(); // 入站请求的根 span：结束时标上请求 ID、结局等，按请求 ID 就能搜到这条 trace
        stats.serverSpan.tag("gateway.request_id", stats.requestId);
        metrics.requestStarted();
        try {
            handle(httpRequest, response, stats);
        } finally {
            // 兜底：任何意料之外的异常也要结算，否则预扣的钱和占用的 TPM 就永远不会退回
            if (!stats.finished) {
                finish(stats.end(Outcome.INTERNAL_ERROR, 500));
            }
            // 舱壁名额最后释放：正常结束、出错、客户端断开（转发循环退出）都会走到这里
            stats.providerPermit.close();
            stats.permit.close();
            metrics.requestFinished();
        }
    }

    private void handle(HttpServletRequest httpRequest, HttpServletResponse response, RequestStats stats)
            throws IOException {
        // 鉴权过滤器已经校验过 key，这里取出来用于限流、计费和日志
        if (httpRequest.getAttribute(ApiKeyAuthFilter.ATTRIBUTE) instanceof ApiKeyInfo key) {
            stats.key = key;
        }
        // 直接读原始字节，不走 @RequestBody：curl -d 默认发表单类型，会被当成表单参数解析掉
        byte[] body = httpRequest.getInputStream().readAllBytes();

        // 1. 解析请求、查路由
        ObjectNode request = parseRequest(body);
        stats.request = request;
        if (request == null) {
            badRequest(response, stats, 400, "Request body must be a JSON object", null);
            return;
        }
        stats.model = request.path("model").asString("");
        stats.stream = request.path("stream").asBoolean(false);
        stats.requestHash = RequestFingerprint.of(request);
        if (stats.model.isEmpty()) {
            badRequest(response, stats, 400, "'model' is required", null);
            return;
        }
        Optional<RoutePlan> plan = router.resolve(stats.model);
        if (plan.isEmpty()) {
            badRequest(response, stats, 404, "The model '" + stats.model + "' does not exist", "model_not_found");
            return;
        }

        // 2. 确定尝试顺序（按权重），并让每个候选上游的适配器翻译请求。
        //    某个上游不支持这个请求（比如 Claude 适配器还不支持工具调用）就跳过它，换支持的上游；
        //    全都不支持才返回 400，而且不浪费任何一次上游调用
        List<Candidate> candidates = new ArrayList<>();
        String incompatibleReason = null;
        for (ResolvedRoute route : plan.get().attemptOrder(ThreadLocalRandom.current(), latency)) {
            try {
                candidates.add(new Candidate(route, route.adapter().buildRequest(request, route, stats.stream)));
            } catch (InvalidRequestException e) {
                incompatibleReason = incompatibleReason == null ? e.getMessage() : incompatibleReason;
            }
        }
        if (candidates.isEmpty()) {
            badRequest(response, stats, 400, incompatibleReason, null);
            return;
        }
        stats.route = candidates.get(0).route(); // 单价按对外模型名定，所有候选都一样

        // 舱壁：全局和这个 key 的并发名额。放在限流之前：过载时不必再去 Redis 预扣、再退回
        Bulkhead.Scope[] rejectedBy = new Bulkhead.Scope[1];
        Bulkhead.Permit permit = bulkhead.enter(stats.key == null ? null : stats.key.id(), rejectedBy);
        if (permit == null) {
            response.setHeader("Retry-After", "1");
            if (rejectedBy[0] == Bulkhead.Scope.KEY) {
                writeError(response, 429, "requests", "Too many concurrent requests for this key. Retry shortly.",
                        "concurrency_limit_exceeded");
                finish(stats.end(Outcome.OVERLOADED, 429));
            } else {
                writeError(response, 503, "service_unavailable", "The gateway is overloaded. Retry shortly.",
                        "gateway_overloaded");
                finish(stats.end(Outcome.OVERLOADED, 503));
            }
            return;
        }
        stats.permit = permit;

        // 3. 限流和预扣费。放在请求翻译之后：格式错误的请求不该占用额度；
        //    只做一次，和后面切换了几个上游无关
        if (stats.key != null) {
            // 账单存不进去（本地日志和数据库都写不进）时不接计费请求：先服务、事后算不清账，比拒绝更糟
            if (stats.key.metered() && !usageLogWriter.acceptingMetered()) {
                writeError(response, 503, "billing_unavailable",
                        "Usage records cannot be stored right now, so metered requests are paused. Retry shortly.",
                        null);
                finish(stats.end(Outcome.BILLING_UNAVAILABLE, 503));
                return;
            }
            stats.promptEstimate = TokenEstimates.prompt(body.length);
            QuotaService.Decision decision;
            GatewayTracing.Step admitSpan = tracing.start("gateway.quota.admit");
            try (var ignored = tracing.inScope(admitSpan)) {
                decision = quotaService.admit(stats.key, stats.route, stats.promptEstimate,
                        TokenEstimates.completion(request, defaultCompletionTokens), stats.requestId);
                admitSpan.tag("decision", switch (decision) {
                    case QuotaService.Rejected r -> "rejected_" + r.reason().name().toLowerCase();
                    case QuotaService.Allowed a -> a.degraded() ? "allowed_degraded" : "allowed";
                });
            } finally {
                admitSpan.end();
            }
            if (decision instanceof QuotaService.Rejected rejected) {
                writeRejection(response, rejected);
                finish(rejected.reason() == QuotaService.Reason.UNAVAILABLE
                        ? stats.end(Outcome.QUOTA_UNAVAILABLE, 503) : stats.end(Outcome.RATE_LIMITED, 429));
                return;
            }
            stats.admission = (QuotaService.Allowed) decision;
        }

        // 4. 依次尝试候选上游，直到拿到一个"可以交给客户端"的响应。
        //    失败切换只发生在这里：此时还没有往客户端写过任何字节，换一个上游客户端完全感知不到。
        //    一旦开始往客户端写流式内容，就再也不能切换了（否则客户端会收到两段拼起来的回答，也会重复计费）
        HttpResponse<InputStream> upstream = null;
        PrimedStream primed = null;
        Attempt last = Attempt.NONE;
        for (Candidate candidate : candidates) {
            if (stats.attempts >= maxAttempts) {
                break;
            }
            CircuitBreaker breaker = upstreamHealth.breaker(candidate.route().providerName());
            if (!breaker.tryAcquirePermission()) {
                continue; // 这个上游已熔断：直接跳过，不白等超时
            }
            // 这个上游的并发名额：满了（它变慢了，在途请求堆起来）就换下一个，不让它占满整个网关
            Bulkhead.Permit providerPermit = bulkhead.provider(candidate.route().providerName());
            if (providerPermit == null) {
                breaker.releasePermission();
                if (last == Attempt.NONE) {
                    last = Attempt.OVERLOADED;
                }
                log.warn("upstream '{}' is at its concurrency limit, trying next", candidate.route().providerName());
                continue;
            }
            stats.attempts++;
            long started = System.nanoTime();
            // 每次尝试一个 span：切换上游时，同一个请求下面会有几个并列的尝试，哪个慢、哪个失败一眼可见
            GatewayTracing.Step attemptSpan = tracing.start("gateway.upstream.attempt")
                    .tag("provider", candidate.route().providerName())
                    .tag("upstream_model", candidate.route().upstreamModel())
                    .tag("attempt", String.valueOf(stats.attempts));
            try (var attemptScope = tracing.inScope(attemptSpan)) {
            try {
                // 同一个请求 ID 带给上游：切换前后的每次尝试在上游日志里都能对回网关这条记录；
                // traceparent 也带上，上游如果做追踪，它的 span 会接在这次尝试下面
                HttpResponse<InputStream> response0 = upstreamClient.send(tracing.inject(
                        candidate.request().setHeader("X-Request-Id", stats.requestId)));
                attemptSpan.tag("http.status", String.valueOf(response0.statusCode()));
                int status = response0.statusCode();
                if (isRetryable(status)) {
                    // 上游自身的问题（限流、过载、5xx）：记为失败，读出错误体留着，换下一个上游
                    byte[] errorBody;
                    try (InputStream in = response0.body()) {
                        errorBody = in.readAllBytes();
                    }
                    breaker.onError(System.nanoTime() - started, TimeUnit.NANOSECONDS,
                            new UpstreamStatusException(status));
                    last = Attempt.errorStatus(candidate.route(), status, errorBody);
                    latency.recordFailure(candidate.route());
                    attemptSpan.tag("result", "retryable_status").error(new UpstreamStatusException(status));
                    log.warn("upstream '{}' returned {}, trying next", candidate.route().providerName(), status);
                    continue;
                }
                if (stats.stream && status == 200) {
                    // 流式的切换边界不是"收到 200"，而是"给客户端写出第一个有效事件"。
                    // 上游可能先回 200、在吐出第一个字之前就断开：这时客户端什么都还没收到，完全可以换下一个上游。
                    // 所以先读到第一个有效事件（有文字或工具调用）为止，暂存起来，读到了才算选定这个上游
                    StreamWatchdog watchdog = StreamWatchdog.forStream(response0.body(), firstEventTimeout,
                            streamIdleTimeout);
                    PrimedStream attempt;
                    GatewayTracing.Step firstEvent = tracing.start("gateway.upstream.first_event");
                    try (var ignored = tracing.inScope(firstEvent)) {
                        attempt = prime(response0, candidate.route(), watchdog);
                        firstEvent.tag("result", attempt != null ? "output"
                                : watchdog.fired() ? "timed_out" : "ended_before_output");
                    } finally {
                        firstEvent.end();
                    }
                    if (attempt == null) {
                        watchdog.close();
                        breaker.onError(System.nanoTime() - started, TimeUnit.NANOSECONDS,
                                new UpstreamStatusException(200));
                        String why = watchdog.fired() ? watchdog.reason() : "stream ended before its first event";
                        last = Attempt.unavailable(why);
                        latency.recordFailure(candidate.route());
                        attemptSpan.tag("result", "no_first_event").event(why);
                        log.warn("upstream '{}' {}, trying next", candidate.route().providerName(), why);
                        continue;
                    }
                    primed = attempt;
                }
                // 200 或客户端错误（400/401/404）：客户端错误是请求本身的问题，换上游也没用，不算上游失败
                breaker.onSuccess(System.nanoTime() - started, TimeUnit.NANOSECONDS);
                if (status == 200) { // 客户端错误（400 等）回得快，不代表上游快，不计入延迟
                    latency.record(candidate.route(), (System.nanoTime() - started) / 1_000_000);
                }
                attemptSpan.tag("result", "selected");
                stats.providerPermit = providerPermit;
                upstream = response0;
                stats.route = candidate.route();
                break;
            } catch (HttpTimeoutException e) {
                breaker.onError(System.nanoTime() - started, TimeUnit.NANOSECONDS, e);
                last = Attempt.TIMEOUT;
                latency.recordFailure(candidate.route());
                attemptSpan.tag("result", "timeout").error(e);
                log.warn("upstream '{}' timed out, trying next", candidate.route().providerName());
            } catch (IOException e) {
                breaker.onError(System.nanoTime() - started, TimeUnit.NANOSECONDS, e);
                last = Attempt.unavailable(describe(e));
                latency.recordFailure(candidate.route());
                attemptSpan.tag("result", "unreachable").error(e);
                log.warn("upstream '{}' unreachable ({}), trying next", candidate.route().providerName(), describe(e));
            } catch (InterruptedException e) {
                breaker.releasePermission();
                Thread.currentThread().interrupt();
                writeError(response, 503, "service_unavailable", "Gateway is shutting down", null);
                finish(stats.end(Outcome.UPSTREAM_UNAVAILABLE, 503));
                return;
            }
            } finally {
                attemptSpan.end();
                if (stats.providerPermit != providerPermit) {
                    providerPermit.close(); // 没选中这个上游：名额马上还回去；选中的要等转发完
                }
            }
        }
        if (upstream == null) {
            writeLastFailure(response, stats, last);
            return;
        }
        ResolvedRoute route = stats.route;

        // 5. 把响应体翻译后转给客户端。try-with-resources 保证上游连接一定被关闭：
        //    正常读完会关；客户端中途断开时提前关，等于主动掐断上游，不再为没人看的输出付钱
        GatewayTracing.Step relaySpan = tracing.start("gateway.relay")
                .tag("provider", route.providerName()).tag("stream", String.valueOf(stats.stream));
        try (InputStream upstreamBody = upstream.body(); var relayScope = tracing.inScope(relaySpan)) {
            int status = upstream.statusCode();
            if (status != 200) {
                // 到这里只剩客户端错误（400 参数错、401 厂商 key 无效等）：状态码透传，错误体翻译成 OpenAI 格式
                byte[] error = route.adapter().toOpenAiError(status, upstreamBody.readAllBytes());
                ErrorResponses.writeJson(response, status, error);
                finish(stats.end(Outcome.UPSTREAM_ERROR_STATUS, status));
            } else if (stats.stream) {
                finish(stats.end(relayStream(primed, response, stats), 200));
            } else {
                relayWhole(upstreamBody, route, response, stats);
            }
        } finally {
            relaySpan.tag("outcome", stats.outcome == null ? "unknown" : stats.outcome.name()).end();
        }
    }

    /** 非流式：读完整个响应体，翻译后一次性写回。响应体很小，全读进内存没问题。 */
    private void relayWhole(InputStream upstreamBody, ResolvedRoute route,
                            HttpServletResponse response, RequestStats stats) throws IOException {
        byte[] body;
        try (StreamWatchdog watchdog = StreamWatchdog.forBody(upstreamBody, streamIdleTimeout)) {
            try {
                body = readWatched(upstreamBody, watchdog);
            } catch (IOException e) {
                if (!watchdog.fired()) {
                    throw e;
                }
                // 响应头到了、响应体读到一半停住：客户端什么都还没收到，回 504，不收钱
                log.warn("upstream '{}' response body stalled: {}", route.providerName(), watchdog.reason());
                writeError(response, 504, "upstream_timeout", "Upstream stopped sending its response", null);
                finish(stats.end(Outcome.UPSTREAM_TIMEOUT, 504));
                return;
            }
        }
        byte[] translated;
        try {
            translated = route.adapter().toOpenAiResponse(body, route);
        } catch (JacksonException e) {
            writeError(response, 502, "upstream_invalid_response", "Upstream returned an unparsable response", null);
            finish(stats.end(Outcome.UPSTREAM_BROKEN, 502));
            return;
        }
        stats.usage = extractUsage(translated);
        if (stats.usage == null) {
            stats.outputChars += TokenEstimates.appendResponseOutput(stats.output, translated); // 没有 usage 时估算用
        }
        ErrorResponses.writeJson(response, 200, translated);
        finish(stats.end(Outcome.OK, 200));
    }

    /** 一个已经读到第一个有效事件的上游流：读取器、翻译器，以及还没写给客户端的事件。 */
    private record PrimedStream(SseEventReader reader, StreamTranslator translator, List<String> pending,
                                boolean complete, StreamWatchdog watchdog) {
    }

    /** 读完非流式响应体，每读到一块数据都告诉看门狗"还在动"。 */
    private static byte[] readWatched(InputStream in, StreamWatchdog watchdog) throws IOException {
        java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
        byte[] buffer = new byte[8192];
        int n;
        while ((n = in.read(buffer)) != -1) {
            out.write(buffer, 0, n);
            watchdog.progress();
        }
        if (watchdog.fired()) {
            throw new IOException(watchdog.reason()); // 被看门狗关掉时读到的"结尾"不是真的结尾
        }
        return out.toByteArray();
    }

    /**
     * 读上游的流，直到第一个"有效事件"：带文字或工具调用的 chunk。之前的事件（只有 role 的开场 chunk 等）
     * 先暂存，不写给客户端。
     *
     * @return 读到了有效事件，或流正常结束（空回答也算正常）；流在那之前断开或被截断则返回 null，可以换上游
     */
    private PrimedStream prime(HttpResponse<InputStream> upstream, ResolvedRoute route, StreamWatchdog watchdog) {
        SseEventReader reader = new SseEventReader(upstream.body());
        StreamTranslator translator = route.adapter().newStreamTranslator(route);
        List<String> pending = new ArrayList<>();
        while (true) {
            SseEvent event;
            try {
                event = reader.next();
            } catch (IOException e) {
                closeQuietly(upstream);
                return null;
            }
            if (event == null) {
                if (translator.isComplete() && !watchdog.fired()) {
                    return new PrimedStream(reader, translator, pending, true, watchdog);
                }
                closeQuietly(upstream);
                return null;
            }
            List<String> translated = translator.translate(event);
            pending.addAll(translated);
            if (translated.stream().anyMatch(ChatCompletionController::isOutput)) {
                watchdog.progress();
                return new PrimedStream(reader, translator, pending, false, watchdog);
            }
        }
    }

    /** 模型真正的输出：非空文字或工具调用。和 TTFT 的判断是同一个标准。 */
    static boolean isOutput(String data) {
        return (data.contains("\"content\":\"") && !data.contains("\"content\":\"\""))
                || data.contains("\"tool_calls\":[");
    }

    private static void closeQuietly(HttpResponse<InputStream> upstream) {
        try {
            upstream.body().close();
        } catch (IOException ignored) {
            // 已经断了的连接，关不掉也无所谓
        }
    }

    /**
     * 流式：先写出准备阶段暂存的事件，再一个一个读上游后续的 SSE 事件，翻译成 OpenAI 格式，每处理完一个事件就 flush。
     *
     * 读和写分开 try：读失败说明上游断了，写失败说明客户端断了，两种情况要区分开记录。
     * 注意：此时已经给客户端写出过内容，出错也不能再换上游了（否则客户端会收到两段拼起来的回答），只能结束这个流。
     */
    private Outcome relayStream(PrimedStream primed, HttpServletResponse response, RequestStats stats)
            throws IOException {
        response.setStatus(200);
        response.setContentType("text/event-stream");
        response.setCharacterEncoding("UTF-8");
        response.setHeader("Cache-Control", "no-cache");
        response.setHeader("X-Accel-Buffering", "no"); // 告诉前面的 Nginx 之类不要缓冲
        OutputStream out = response.getOutputStream();
        SseEventReader reader = primed.reader();
        StreamTranslator translator = primed.translator();
        try (StreamWatchdog watchdog = primed.watchdog()) {
            return relayEvents(primed, reader, translator, watchdog, out, stats);
        }
    }

    private Outcome relayEvents(PrimedStream primed, SseEventReader reader, StreamTranslator translator,
                                StreamWatchdog watchdog, OutputStream out, RequestStats stats) {
        List<String> translated = primed.pending();
        while (true) {
            if (!translated.isEmpty()) {
                try {
                    for (String data : translated) {
                        stats.observeStreamData(data, this);
                        out.write(("data: " + data + "\n\n").getBytes(StandardCharsets.UTF_8));
                    }
                    out.flush(); // 一个上游事件处理完，马上推给客户端
                } catch (IOException e) {
                    // 方法返回时 try-with-resources 会关闭上游 InputStream，上游连接随之断开
                    return Outcome.CLIENT_ABORT;
                }
            }
            SseEvent event;
            try {
                event = reader.next();
            } catch (IOException e) {
                if (watchdog.fired()) {
                    log.warn("upstream stream stalled: {}", watchdog.reason());
                    return Outcome.UPSTREAM_STALLED;
                }
                log.warn("upstream stream broke: {}", e.getMessage());
                return Outcome.UPSTREAM_BROKEN;
            }
            if (event == null) {
                if (watchdog.fired()) {
                    log.warn("upstream stream stalled: {}", watchdog.reason());
                    return Outcome.UPSTREAM_STALLED;
                }
                // 上游关闭了连接。收到过结束标志才算正常结束，否则是被截断了
                return translator.isComplete() ? Outcome.OK : Outcome.UPSTREAM_BROKEN;
            }
            translated = translator.translate(event);
            if (translated.stream().anyMatch(ChatCompletionController::isOutput)) {
                watchdog.progress();
            }
        }
    }

    /**
     * 请求结束：确定用量 → 算钱 → 结算 Redis 里的预扣 → 异步写用量日志 → 打日志。
     * 每个请求恰好调用一次（finished 标志 + 外层 finally 保证）。
     */
    private void finish(RequestStats stats) {
        GatewayTracing.Step settleSpan = tracing.start("gateway.settle");
        try (var ignored = tracing.inScope(settleSpan)) {
            settleAndLog(stats);
        } finally {
            settleSpan.end();
            // 根 span 上的这些标签，让 Tempo 里能按请求 ID、来源、结局搜 trace
            stats.serverSpan
                    .tag("gateway.model", stats.model)
                    .tag("gateway.provider", stats.route == null ? "-" : stats.route.providerName())
                    .tag("gateway.client", stats.client == null ? "-" : stats.client)
                    .tag("gateway.outcome", stats.outcome == null ? "-" : stats.outcome.name())
                    .tag("gateway.attempts", String.valueOf(stats.attempts));
        }
    }

    private void settleAndLog(RequestStats stats) {
        stats.finished = true;

        // 用量：优先用上游返回的真实 usage；没有的话（客户端中途断开、上游被截断），用分词器估：
        // 输入数请求里的消息和工具定义，输出数模型已经输出的文字（见 TokenEstimates）。
        // 有真实 usage 时按 estimateShadowRate 抽样再估一遍，记下来对比误差
        int promptTokens = 0;
        int completionTokens = 0;
        boolean estimated = false;
        UsageRecord.Estimates estimates = UsageRecord.Estimates.NONE;
        Integer chunks = stats.stream ? stats.contentChunks : null;
        if (stats.usage != null) {
            promptTokens = stats.usage.path("prompt_tokens").asInt(0);
            completionTokens = stats.usage.path("completion_tokens").asInt(0);
            if (stats.route != null && estimateShadowRate > 0
                    && ThreadLocalRandom.current().nextDouble() < estimateShadowRate) {
                TokenCalibration calibration = stats.route.tokenCalibration();
                estimates = new UsageRecord.Estimates(calibration.label(), estimatePrompt(stats, calibration),
                        estimateCompletion(stats, calibration), chunks);
            } else {
                estimates = new UsageRecord.Estimates(null, null, null, chunks);
            }
        } else if (stats.outcome.upstreamMayHaveGenerated() && stats.route != null) {
            TokenCalibration calibration = stats.route.tokenCalibration();
            promptTokens = estimatePrompt(stats, calibration);
            completionTokens = estimateCompletion(stats, calibration);
            estimated = true;
            estimates = new UsageRecord.Estimates(calibration.label(), null, null, chunks);
        }
        long costMicros = stats.route == null ? 0
                : Pricing.costMicros(promptTokens, completionTokens, stats.route.inputPrice(), stats.route.outputPrice());

        // 先记账、确认落盘，再在 Redis 结算（见 UsageSettlement）。Redis 没结算上的（降级放行、此刻不可用），
        // 记录带着 redis_pending 进数据库，Redis 恢复后由对账补上
        if (stats.key != null) {
            settlement.complete(new UsageRecord(stats.requestId, stats.key.id(), stats.key.metered(),
                    stats.model, stats.route == null ? "-" : stats.route.providerName(), stats.stream,
                    stats.status, stats.outcome.name(), promptTokens, completionTokens, estimated, costMicros,
                    stats.ttftMillis() < 0 ? null : (int) stats.ttftMillis(), (int) stats.totalMillis(),
                    LocalDateTime.now(), false, Math.max(1, stats.attempts), stats.client,
                    stats.requestHash, estimates), stats.admission, promptTokens + completionTokens, costMicros);
        }
        // 指标的 model 标签只用配置里的模型名：客户端乱填的名字不能进标签，否则时间序列数量会失控
        metrics.record(new GatewayMetrics.Sample(
                stats.route == null ? "unknown" : stats.route.alias(),
                stats.route == null ? "-" : stats.route.providerName(),
                stats.stream, stats.outcome.name(), stats.status,
                Duration.ofNanos(stats.endNanos - stats.startNanos),
                stats.firstTokenNanos < 0 ? null : Duration.ofNanos(stats.firstTokenNanos - stats.startNanos),
                promptTokens, completionTokens, costMicros, stats.attempts > 1));
        log.info("chat.completions id={} key={} client={} model={} provider={} attempts={} stream={} status={} "
                        + "outcome={} ttft_ms={} total_ms={} tokens={}+{}{} cost_micros={}",
                stats.requestId, stats.key == null ? null : stats.key.id(), stats.client, stats.model,
                stats.route == null ? "-" : stats.route.providerName(), stats.attempts, stats.stream,
                stats.status, stats.outcome, stats.ttftMillis(), stats.totalMillis(),
                promptTokens, completionTokens, estimated ? "(est)" : "", costMicros);
    }

    private static int estimatePrompt(RequestStats stats, TokenCalibration calibration) {
        return stats.request == null ? stats.promptEstimate : TokenEstimates.promptTokens(stats.request, calibration);
    }

    /** 攒到了输出文字就用分词器数；一个字都没攒到（解析不了的格式）才退回按 chunk 数 */
    private static int estimateCompletion(RequestStats stats, TokenCalibration calibration) {
        return stats.outputChars > 0
                ? TokenEstimates.completionTokens(stats.output, stats.outputChars, calibration)
                : stats.contentChunks;
    }

    /**
     * 被限流时的响应，格式和响应头都照着 OpenAI 来，现成的 SDK 能识别并自动退避重试。
     */
    private void writeRejection(HttpServletResponse response, QuotaService.Rejected rejected) throws IOException {
        switch (rejected.reason()) {
            case REQUESTS, TOKENS -> {
                boolean requests = rejected.reason() == QuotaService.Reason.REQUESTS;
                String unit = requests ? "requests" : "tokens";
                response.setHeader("x-ratelimit-limit-" + unit, String.valueOf(rejected.limit()));
                response.setHeader("x-ratelimit-remaining-" + unit, "0");
                if (rejected.retryAfterMs() < 0) {
                    // 这一个请求本身就超过上限：等多久都不会过，不给 Retry-After，免得客户端白白重试
                    writeError(response, 400, "invalid_request_error", "This request needs more " + unit
                            + " than this key's per-minute limit (" + rejected.limit() + ") allows at once.",
                            "request_exceeds_rate_limit");
                    return;
                }
                // 重试时间按滑动窗口算到"再发一次就能过"为止（假设期间没有别的请求），不是当前窗口的剩余时间
                long seconds = Math.max(1, (rejected.retryAfterMs() + 999) / 1000);
                response.setHeader("Retry-After", String.valueOf(seconds));
                response.setHeader("x-ratelimit-reset-" + unit, seconds + "s");
                writeError(response, 429, unit, "Rate limit reached for " + unit + " per minute. Limit: "
                        + rejected.limit() + ". Retry in " + seconds + "s.", "rate_limit_exceeded");
            }
            case UNAVAILABLE -> {
                // Redis 不可用、按降级策略拒绝：不是客户端超额，是网关暂时不能保证不超额。503 + 很短的 Retry-After
                response.setHeader("Retry-After", String.valueOf(Math.max(1, rejected.retryAfterMs() / 1000)));
                writeError(response, 503, "quota_unavailable",
                        "Rate limiting is temporarily unavailable, so requests for this key are paused. Retry shortly.",
                        "quota_unavailable");
            }
            case BALANCE -> writeError(response, 429, "insufficient_quota",
                    "You exceeded your current quota. Remaining balance: $"
                            + Pricing.microsToUsd(Math.max(0, rejected.limit())).toPlainString(),
                    "insufficient_quota");
        }
    }

    /** 调用方自报的来源，只留字母数字和 . _ -，最长 32 个字符：它会进用量表和日志，不能任由客户端塞内容。 */
    static String clientLabel(String header) {
        if (header == null) {
            return null;
        }
        String label = header.replaceAll("[^A-Za-z0-9._-]", "");
        if (label.isEmpty()) {
            return null;
        }
        return label.length() > 32 ? label.substring(0, 32) : label;
    }

    /** 一个候选上游，以及已经翻译好的请求。 */
    private record Candidate(ResolvedRoute route, HttpRequest.Builder request) {
    }

    /** 最近一次失败的尝试是什么情况，所有上游都失败时据此决定返回什么。 */
    private record Attempt(String kind, ResolvedRoute route, int status, byte[] body, String detail) {
        static final Attempt NONE = new Attempt("none", null, 0, null, null);
        static final Attempt TIMEOUT = new Attempt("timeout", null, 0, null, null);
        static final Attempt OVERLOADED = new Attempt("overloaded", null, 0, null, null);

        static Attempt errorStatus(ResolvedRoute route, int status, byte[] body) {
            return new Attempt("status", route, status, body, null);
        }

        static Attempt unavailable(String detail) {
            return new Attempt("unavailable", null, 0, null, detail);
        }
    }

    /** 熔断器需要一个异常对象来记录"上游返回了错误状态码"这种失败。 */
    static final class UpstreamStatusException extends RuntimeException {
        UpstreamStatusException(int status) {
            super("upstream returned HTTP " + status, null, false, false);
        }
    }

    /** 值得换个上游重试的状态码：限流（429）、过载（529，Anthropic）和各种 5xx。 */
    static boolean isRetryable(int status) {
        return status == 429 || status >= 500;
    }

    /** 所有候选上游都失败了：返回最后一次失败的情况。 */
    private void writeLastFailure(HttpServletResponse response, RequestStats stats, Attempt last) throws IOException {
        switch (last.kind()) {
            case "status" -> {
                // 上游的错误状态码和错误信息原样透传（翻译成 OpenAI 格式），让客户端知道真实原因
                ErrorResponses.writeJson(response, last.status(),
                        last.route().adapter().toOpenAiError(last.status(), last.body()));
                finish(stats.end(Outcome.UPSTREAM_ERROR_STATUS, last.status()));
            }
            case "timeout" -> {
                writeError(response, 504, "upstream_timeout", "Upstream did not respond in time", null);
                finish(stats.end(Outcome.UPSTREAM_TIMEOUT, 504));
            }
            case "unavailable" -> {
                writeError(response, 502, "upstream_unavailable", "Cannot reach upstream: " + last.detail(), null);
                finish(stats.end(Outcome.UPSTREAM_UNAVAILABLE, 502));
            }
            case "overloaded" -> {
                // 一次都没尝试：上游都在并发上限（或者熔断）。快速失败
                response.setHeader("Retry-After", "1");
                writeError(response, 503, "upstream_unavailable",
                        "All upstreams for this model are at their concurrency limit", "upstream_overloaded");
                finish(stats.end(Outcome.OVERLOADED, 503));
            }
            default -> {
                // 一次都没尝试：所有上游都处于熔断状态。快速失败，不让请求挂着等
                writeError(response, 503, "upstream_unavailable",
                        "All upstreams for this model are temporarily unavailable", "circuit_open");
                finish(stats.end(Outcome.UPSTREAM_UNAVAILABLE, 503));
            }
        }
    }

    /** 有些异常（比如连接被拒绝）message 是 null，这时用异常类名代替 */
    private static String describe(Exception e) {
        return e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
    }

    private ObjectNode parseRequest(byte[] body) {
        try {
            return jsonMapper.readTree(body) instanceof ObjectNode node ? node : null;
        } catch (JacksonException e) {
            return null;
        }
    }

    JsonNode extractUsage(byte[] json) {
        try {
            JsonNode usage = jsonMapper.readTree(json).get("usage");
            return usage != null && usage.isObject() ? usage : null;
        } catch (JacksonException e) {
            return null;
        }
    }

    private void badRequest(HttpServletResponse response, RequestStats stats, int status,
                            String message, String code) throws IOException {
        writeError(response, status, "invalid_request_error", message, code);
        finish(stats.end(Outcome.BAD_REQUEST, status));
    }

    private void writeError(HttpServletResponse response, int status, String type,
                            String message, String code) throws IOException {
        errors.write(response, status, type, message, code);
    }

    /** 单个请求从头到尾的状态：耗时、用量、限流准入信息。 */
    static final class RequestStats {
        final String requestId = UUID.randomUUID().toString();
        String client;
        String requestHash;
        io.micrometer.tracing.Span serverSpan = io.micrometer.tracing.Span.NOOP;
        final long startNanos = System.nanoTime();
        long firstTokenNanos = -1;
        long endNanos;
        boolean finished;
        Bulkhead.Permit permit = Bulkhead.NONE;
        Bulkhead.Permit providerPermit = Bulkhead.NONE;
        ApiKeyInfo key;
        ResolvedRoute route;
        QuotaService.Allowed admission;
        String model = "";
        boolean stream;
        int status;
        Outcome outcome;
        JsonNode usage;
        ObjectNode request;
        int promptEstimate;
        int contentChunks;
        /** 模型已经输出的文字（正文、推理、工具调用），没有 usage 时用分词器估输出 token；outputChars 是总字符数 */
        final StringBuilder output = new StringBuilder();
        long outputChars;
        int attempts;

        /** data 已经是翻译后的 OpenAI 格式，所以对所有厂商都用同一套判断。 */
        void observeStreamData(String data, ChatCompletionController owner) {
            // 模型真正"开始输出"的 chunk：第一个用来算 TTFT，总数用来在没有 usage 时估算输出 token。
            // 两种都算：带非空文字的，和带工具调用的。agent 的一轮回复经常只有工具调用、没有文字，
            // 只看文字的话，这种请求的 TTFT 会是空的，客户端中途断开时输出 token 也会估成 0（少收钱）
            boolean output = isOutput(data);
            if (output) {
                contentChunks++;
                if (firstTokenNanos < 0) {
                    firstTokenNanos = System.nanoTime();
                }
            }
            // 推理内容（DeepSeek 的 reasoning_content）不算首 token，但同样按输出 token 收费，所以也要攒
            if (output || data.contains("\"reasoning_content\":\"")) {
                outputChars += TokenEstimates.appendStreamOutput(this.output, data);
            }
            if (data.contains("\"usage\"")) {
                JsonNode parsed = owner.extractUsage(data.getBytes(StandardCharsets.UTF_8));
                if (parsed != null) {
                    usage = parsed;
                }
            }
        }

        RequestStats end(Outcome outcome, int status) {
            this.outcome = outcome;
            this.status = status;
            this.endNanos = System.nanoTime();
            return this;
        }

        long ttftMillis() {
            return firstTokenNanos < 0 ? -1 : (firstTokenNanos - startNanos) / 1_000_000;
        }

        long totalMillis() {
            return (endNanos - startNanos) / 1_000_000;
        }
    }
}
