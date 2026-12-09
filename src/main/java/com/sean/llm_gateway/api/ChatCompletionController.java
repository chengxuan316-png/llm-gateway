package com.sean.llm_gateway.api;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

import com.sean.llm_gateway.auth.ApiKeyAuthFilter;
import com.sean.llm_gateway.auth.ApiKeyInfo;
import com.sean.llm_gateway.config.GatewayProperties;
import com.sean.llm_gateway.provider.InvalidRequestException;
import com.sean.llm_gateway.provider.ModelRouter;
import com.sean.llm_gateway.provider.ResolvedRoute;
import com.sean.llm_gateway.provider.StreamTranslator;
import com.sean.llm_gateway.quota.Pricing;
import com.sean.llm_gateway.quota.QuotaService;
import com.sean.llm_gateway.quota.TokenEstimates;
import com.sean.llm_gateway.quota.UsageLogWriter;
import com.sean.llm_gateway.quota.UsageRecord;
import com.sean.llm_gateway.sse.SseEvent;
import com.sean.llm_gateway.sse.SseEventReader;
import com.sean.llm_gateway.upstream.UpstreamClient;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * 对外暴露 OpenAI 兼容的 /v1/chat/completions。
 *
 * 处理流程：解析请求 → 按 model 查路由 → 适配器翻译请求 → 限流和预扣费 → 调上游
 *          → 适配器翻译响应 → 写回客户端 → 结算、记用量日志。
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
    private final int defaultCompletionTokens;

    public ChatCompletionController(ModelRouter router, UpstreamClient upstreamClient, QuotaService quotaService,
                                    UsageLogWriter usageLogWriter, JsonMapper jsonMapper, ErrorResponses errors,
                                    GatewayProperties properties) {
        this.router = router;
        this.upstreamClient = upstreamClient;
        this.quotaService = quotaService;
        this.usageLogWriter = usageLogWriter;
        this.jsonMapper = jsonMapper;
        this.errors = errors;
        this.defaultCompletionTokens = properties.quota().defaultCompletionTokens();
    }

    /** 一次请求的结局，写进日志和用量表，后面接监控时会变成指标的标签。 */
    enum Outcome {
        OK, BAD_REQUEST, RATE_LIMITED, UPSTREAM_ERROR_STATUS, UPSTREAM_UNAVAILABLE, UPSTREAM_TIMEOUT,
        UPSTREAM_BROKEN, CLIENT_ABORT, INTERNAL_ERROR;

        /** 上游是否可能已经产生了输出（需要计费） */
        boolean upstreamMayHaveGenerated() {
            return this == OK || this == CLIENT_ABORT || this == UPSTREAM_BROKEN;
        }
    }

    @PostMapping("/v1/chat/completions")
    public void chatCompletions(HttpServletRequest httpRequest, HttpServletResponse response) throws IOException {
        RequestStats stats = new RequestStats();
        response.setHeader("X-Request-Id", stats.requestId); // 用户报问题时带上它，就能在日志里定位到这个请求
        try {
            handle(httpRequest, response, stats);
        } finally {
            // 兜底：任何意料之外的异常也要结算，否则预扣的钱和占用的 TPM 就永远不会退回
            if (!stats.finished) {
                finish(stats.end(Outcome.INTERNAL_ERROR, 500));
            }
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
        if (request == null) {
            badRequest(response, stats, 400, "Request body must be a JSON object", null);
            return;
        }
        stats.model = request.path("model").asString("");
        stats.stream = request.path("stream").asBoolean(false);
        if (stats.model.isEmpty()) {
            badRequest(response, stats, 400, "'model' is required", null);
            return;
        }
        Optional<ResolvedRoute> resolved = router.resolve(stats.model);
        if (resolved.isEmpty()) {
            badRequest(response, stats, 404, "The model '" + stats.model + "' does not exist", "model_not_found");
            return;
        }
        ResolvedRoute route = resolved.get();
        stats.route = route;

        // 2. 适配器把 OpenAI 格式翻译成上游格式；不支持的功能在这里就拒绝，不浪费一次上游调用
        HttpRequest.Builder upstreamRequest;
        try {
            upstreamRequest = route.adapter().buildRequest(request, route, stats.stream);
        } catch (InvalidRequestException e) {
            badRequest(response, stats, 400, e.getMessage(), null);
            return;
        }

        // 3. 限流和预扣费。放在请求翻译之后：格式错误的请求不该占用额度
        if (stats.key != null) {
            stats.promptEstimate = TokenEstimates.prompt(body.length);
            QuotaService.Decision decision = quotaService.admit(stats.key, route, stats.promptEstimate,
                    TokenEstimates.completion(request, defaultCompletionTokens));
            if (decision instanceof QuotaService.Rejected rejected) {
                writeRejection(response, rejected);
                finish(stats.end(Outcome.RATE_LIMITED, 429));
                return;
            }
            stats.admission = (QuotaService.Allowed) decision;
        }

        // 4. 调上游。到这里只等到了响应头，响应体还没开始读
        HttpResponse<InputStream> upstream;
        try {
            upstream = upstreamClient.send(upstreamRequest);
        } catch (HttpTimeoutException e) {
            writeError(response, 504, "upstream_timeout", "Upstream did not respond in time", null);
            finish(stats.end(Outcome.UPSTREAM_TIMEOUT, 504));
            return;
        } catch (IOException e) {
            writeError(response, 502, "upstream_unavailable", "Cannot reach upstream: " + describe(e), null);
            finish(stats.end(Outcome.UPSTREAM_UNAVAILABLE, 502));
            return;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            writeError(response, 503, "service_unavailable", "Gateway is shutting down", null);
            finish(stats.end(Outcome.UPSTREAM_UNAVAILABLE, 503));
            return;
        }

        // 5. 把响应体翻译后转给客户端。try-with-resources 保证上游连接一定被关闭：
        //    正常读完会关；客户端中途断开时提前关，等于主动掐断上游，不再为没人看的输出付钱
        try (InputStream upstreamBody = upstream.body()) {
            int status = upstream.statusCode();
            if (status != 200) {
                // 上游报错（限流 429、鉴权 401 等）：状态码透传，错误体翻译成 OpenAI 格式
                byte[] error = route.adapter().toOpenAiError(status, upstreamBody.readAllBytes());
                ErrorResponses.writeJson(response, status, error);
                finish(stats.end(Outcome.UPSTREAM_ERROR_STATUS, status));
            } else if (stats.stream) {
                finish(stats.end(relayStream(upstreamBody, route, response, stats), 200));
            } else {
                relayWhole(upstreamBody, route, response, stats);
            }
        }
    }

    /** 非流式：读完整个响应体，翻译后一次性写回。响应体很小，全读进内存没问题。 */
    private void relayWhole(InputStream upstreamBody, ResolvedRoute route,
                            HttpServletResponse response, RequestStats stats) throws IOException {
        byte[] translated;
        try {
            translated = route.adapter().toOpenAiResponse(upstreamBody.readAllBytes(), route);
        } catch (JacksonException e) {
            writeError(response, 502, "upstream_invalid_response", "Upstream returned an unparsable response", null);
            finish(stats.end(Outcome.UPSTREAM_BROKEN, 502));
            return;
        }
        stats.usage = extractUsage(translated);
        ErrorResponses.writeJson(response, 200, translated);
        finish(stats.end(Outcome.OK, 200));
    }

    /**
     * 流式：一个一个读上游的 SSE 事件，交给翻译器转成 OpenAI 格式，每处理完一个事件就 flush。
     *
     * 读和写分开 try：读失败说明上游断了，写失败说明客户端断了，两种情况要区分开记录。
     * 注意：此时状态码 200 已经发出去，出错也没法再改状态码了，只能结束这个流。
     */
    private Outcome relayStream(InputStream upstreamBody, ResolvedRoute route,
                                HttpServletResponse response, RequestStats stats) throws IOException {
        response.setStatus(200);
        response.setContentType("text/event-stream");
        response.setCharacterEncoding("UTF-8");
        response.setHeader("Cache-Control", "no-cache");
        response.setHeader("X-Accel-Buffering", "no"); // 告诉前面的 Nginx 之类不要缓冲
        OutputStream out = response.getOutputStream();
        SseEventReader reader = new SseEventReader(upstreamBody);
        StreamTranslator translator = route.adapter().newStreamTranslator(route);

        while (true) {
            SseEvent event;
            try {
                event = reader.next();
            } catch (IOException e) {
                log.warn("upstream stream broke: {}", e.getMessage());
                return Outcome.UPSTREAM_BROKEN;
            }
            if (event == null) {
                // 上游关闭了连接。收到过结束标志才算正常结束，否则是被截断了
                return translator.isComplete() ? Outcome.OK : Outcome.UPSTREAM_BROKEN;
            }
            List<String> translated = translator.translate(event);
            if (translated.isEmpty()) {
                continue;
            }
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
    }

    /**
     * 请求结束：确定用量 → 算钱 → 结算 Redis 里的预扣 → 异步写用量日志 → 打日志。
     * 每个请求恰好调用一次（finished 标志 + 外层 finally 保证）。
     */
    private void finish(RequestStats stats) {
        stats.finished = true;

        // 用量：优先用上游返回的真实 usage；没有的话（客户端中途断开、上游被截断），
        // 输入按请求大小估，输出按收到的内容 chunk 数估（通常一个 chunk 约等于一个 token）
        int promptTokens = 0;
        int completionTokens = 0;
        boolean estimated = false;
        if (stats.usage != null) {
            promptTokens = stats.usage.path("prompt_tokens").asInt(0);
            completionTokens = stats.usage.path("completion_tokens").asInt(0);
        } else if (stats.outcome.upstreamMayHaveGenerated() && stats.route != null) {
            promptTokens = stats.promptEstimate;
            completionTokens = stats.contentChunks;
            estimated = true;
        }
        long costMicros = stats.route == null ? 0
                : Pricing.costMicros(promptTokens, completionTokens, stats.route.inputPrice(), stats.route.outputPrice());

        if (stats.admission != null) {
            quotaService.settle(stats.admission, promptTokens + completionTokens, costMicros);
        }
        if (stats.key != null) {
            usageLogWriter.submit(new UsageRecord(stats.requestId, stats.key.id(), stats.key.metered(),
                    stats.model, stats.route == null ? "-" : stats.route.providerName(), stats.stream,
                    stats.status, stats.outcome.name(), promptTokens, completionTokens, estimated, costMicros,
                    stats.ttftMillis() < 0 ? null : (int) stats.ttftMillis(), (int) stats.totalMillis(),
                    LocalDateTime.now()));
        }
        log.info("chat.completions id={} key={} model={} stream={} status={} outcome={} ttft_ms={} total_ms={} "
                        + "tokens={}+{}{} cost_micros={}",
                stats.requestId, stats.key == null ? null : stats.key.id(), stats.model, stats.stream,
                stats.status, stats.outcome, stats.ttftMillis(), stats.totalMillis(),
                promptTokens, completionTokens, estimated ? "(est)" : "", costMicros);
    }

    /**
     * 被限流时的响应，格式和响应头都照着 OpenAI 来，现成的 SDK 能识别并自动退避重试。
     */
    private void writeRejection(HttpServletResponse response, QuotaService.Rejected rejected) throws IOException {
        switch (rejected.reason()) {
            case REQUESTS, TOKENS -> {
                boolean requests = rejected.reason() == QuotaService.Reason.REQUESTS;
                String unit = requests ? "requests" : "tokens";
                response.setHeader("Retry-After", String.valueOf((rejected.retryAfterMs() + 999) / 1000));
                response.setHeader("x-ratelimit-limit-" + unit, String.valueOf(rejected.limit()));
                response.setHeader("x-ratelimit-remaining-" + unit, "0");
                writeError(response, 429, unit, "Rate limit reached for " + unit + " per minute. Limit: "
                        + rejected.limit() + ". Please retry after the time in the Retry-After header.",
                        "rate_limit_exceeded");
            }
            case BALANCE -> writeError(response, 429, "insufficient_quota",
                    "You exceeded your current quota. Remaining balance: $"
                            + Pricing.microsToUsd(Math.max(0, rejected.limit())).toPlainString(),
                    "insufficient_quota");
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
        final long startNanos = System.nanoTime();
        long firstTokenNanos = -1;
        long endNanos;
        boolean finished;
        ApiKeyInfo key;
        ResolvedRoute route;
        QuotaService.Allowed admission;
        String model = "";
        boolean stream;
        int status;
        Outcome outcome;
        JsonNode usage;
        int promptEstimate;
        int contentChunks;

        /** data 已经是翻译后的 OpenAI 格式，所以对所有厂商都用同一套判断。 */
        void observeStreamData(String data, ChatCompletionController owner) {
            // 带非空内容的 chunk：第一个用来算 TTFT，总数用来在没有 usage 时估算输出 token
            if (data.contains("\"content\":\"") && !data.contains("\"content\":\"\"")) {
                contentChunks++;
                if (firstTokenNanos < 0) {
                    firstTokenNanos = System.nanoTime();
                }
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
