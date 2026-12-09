package com.sean.llm_gateway.api;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Optional;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

import com.sean.llm_gateway.auth.ApiKeyAuthFilter;
import com.sean.llm_gateway.auth.ApiKeyInfo;
import com.sean.llm_gateway.provider.InvalidRequestException;
import com.sean.llm_gateway.provider.ModelRouter;
import com.sean.llm_gateway.provider.ResolvedRoute;
import com.sean.llm_gateway.provider.StreamTranslator;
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
 * 处理流程：解析请求 → 按 model 查路由 → 适配器翻译请求 → 调上游 → 适配器翻译响应 → 写回客户端。
 * Controller 只负责这个流程本身，和具体厂商的格式无关，格式差异全部在适配器里处理。
 *
 * 整个方法是同步阻塞的写法：每个请求跑在自己的虚拟线程上，
 * 等上游、写客户端时阻塞都没关系，阻塞期间虚拟线程会让出 carrier。
 */
@RestController
public class ChatCompletionController {

    private static final Logger log = LoggerFactory.getLogger(ChatCompletionController.class);

    private final ModelRouter router;
    private final UpstreamClient upstreamClient;
    private final JsonMapper jsonMapper;
    private final ErrorResponses errors;

    public ChatCompletionController(ModelRouter router, UpstreamClient upstreamClient, JsonMapper jsonMapper,
                                    ErrorResponses errors) {
        this.router = router;
        this.upstreamClient = upstreamClient;
        this.jsonMapper = jsonMapper;
        this.errors = errors;
    }

    /** 一次请求的结局，写进日志，后面接监控时会变成指标的标签。 */
    enum Outcome {
        OK, BAD_REQUEST, UPSTREAM_ERROR_STATUS, UPSTREAM_UNAVAILABLE, UPSTREAM_TIMEOUT, UPSTREAM_BROKEN, CLIENT_ABORT
    }

    @PostMapping("/v1/chat/completions")
    public void chatCompletions(HttpServletRequest httpRequest, HttpServletResponse response) throws IOException {
        RequestStats stats = new RequestStats();
        // 鉴权过滤器已经校验过 key，这里只取出来记日志（后面限流、计费也按它来）
        if (httpRequest.getAttribute(ApiKeyAuthFilter.ATTRIBUTE) instanceof ApiKeyInfo key) {
            stats.keyId = key.id();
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
        stats.provider = route.providerName();

        // 2. 适配器把 OpenAI 格式翻译成上游格式；不支持的功能在这里就拒绝，不浪费一次上游调用
        HttpRequest.Builder upstreamRequest = buildUpstreamRequest(route, request, stats.stream, response, stats);
        if (upstreamRequest == null) {
            return;
        }

        // 3. 调上游。到这里只等到了响应头，响应体还没开始读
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

        // 4. 把响应体翻译后转给客户端。try-with-resources 保证上游连接一定被关闭：
        //    正常读完会关；客户端中途断开时提前关，等于主动掐断上游，不再为没人看的输出付钱
        try (InputStream upstreamBody = upstream.body()) {
            int status = upstream.statusCode();
            if (status != 200) {
                // 上游报错（限流 429、鉴权 401 等）：状态码透传，错误体翻译成 OpenAI 格式
                byte[] error = route.adapter().toOpenAiError(status, upstreamBody.readAllBytes());
                writeJson(response, status, error);
                finish(stats.end(Outcome.UPSTREAM_ERROR_STATUS, status));
            } else if (stats.stream) {
                finish(stats.end(relayStream(upstreamBody, route, response, stats), 200));
            } else {
                relayWhole(upstreamBody, route, response, stats);
            }
        }
    }

    private HttpRequest.Builder buildUpstreamRequest(ResolvedRoute route, ObjectNode request,
            boolean stream, HttpServletResponse response, RequestStats stats) throws IOException {
        try {
            return route.adapter().buildRequest(request, route, stream);
        } catch (InvalidRequestException e) {
            badRequest(response, stats, 400, e.getMessage(), null);
            return null;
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
        writeJson(response, 200, translated);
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

    private static void writeJson(HttpServletResponse response, int status, byte[] body) throws IOException {
        ErrorResponses.writeJson(response, status, body);
    }

    private void finish(RequestStats stats) {
        log.info("chat.completions key={} model={} provider={} stream={} status={} outcome={} ttft_ms={} total_ms={} usage={}",
                stats.keyId, stats.model, stats.provider, stats.stream, stats.status, stats.outcome,
                stats.ttftMillis(), stats.totalMillis(), stats.usage);
    }

    /** 记录单个请求的耗时和用量。P4 接监控时，这些数据会上报成指标。 */
    static final class RequestStats {
        final long startNanos = System.nanoTime();
        long firstTokenNanos = -1;
        long endNanos;
        String model = "";
        String provider = "-";
        Long keyId;
        boolean stream;
        int status;
        Outcome outcome;
        JsonNode usage;

        /** data 已经是翻译后的 OpenAI 格式，所以对所有厂商都用同一套判断。 */
        void observeStreamData(String data, ChatCompletionController owner) {
            // TTFT：第一个带非空内容的 chunk 写给客户端的时间（第一个 chunk 通常只有 role，不算）
            if (firstTokenNanos < 0 && data.contains("\"content\":\"") && !data.contains("\"content\":\"\"")) {
                firstTokenNanos = System.nanoTime();
            }
            // usage chunk 用于计费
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
