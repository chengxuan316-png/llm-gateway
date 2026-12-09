package com.sean.llm_gateway.api;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

import com.sean.llm_gateway.upstream.UpstreamClient;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * 对外暴露 OpenAI 兼容的 /v1/chat/completions，把请求转发给上游，再把结果原样返回。
 *
 * 整个方法是同步阻塞的写法：每个请求跑在自己的虚拟线程上，
 * 等上游、写客户端时阻塞都没关系，阻塞期间虚拟线程会让出 carrier。
 */
@RestController
public class ChatCompletionController {

    private static final Logger log = LoggerFactory.getLogger(ChatCompletionController.class);

    private final UpstreamClient upstreamClient;
    private final JsonMapper jsonMapper;

    public ChatCompletionController(UpstreamClient upstreamClient, JsonMapper jsonMapper) {
        this.upstreamClient = upstreamClient;
        this.jsonMapper = jsonMapper;
    }

    /** 一次请求的结局，写进日志，后面接监控时会变成指标的标签。 */
    enum Outcome { OK, UPSTREAM_ERROR_STATUS, UPSTREAM_UNAVAILABLE, UPSTREAM_TIMEOUT, UPSTREAM_BROKEN, CLIENT_ABORT, BAD_REQUEST }

    @PostMapping("/v1/chat/completions")
    public void chatCompletions(HttpServletRequest httpRequest, HttpServletResponse response) throws IOException {
        RequestStats stats = new RequestStats();
        // 直接读原始字节，不走 @RequestBody：curl -d 默认发表单类型，会被当成表单参数解析掉
        byte[] body = httpRequest.getInputStream().readAllBytes();

        // 1. 解析请求，只关心两件事：是不是流式；流式的话要求上游带上 usage
        ObjectNode request = parseRequest(body);
        if (request == null) {
            writeError(response, 400, "invalid_request_error", "Request body must be a JSON object");
            finish(stats.end(Outcome.BAD_REQUEST, 400));
            return;
        }
        stats.model = request.path("model").asString("");
        stats.stream = request.path("stream").asBoolean(false);
        if (stats.stream) {
            // OpenAI 的流式响应默认不返回 usage，必须显式要求，否则网关没法按 token 计费
            JsonNode existing = request.get("stream_options");
            ObjectNode options = existing instanceof ObjectNode o ? o : request.putObject("stream_options");
            options.put("include_usage", true);
        }

        // 2. 调上游。到这里只等到了响应头，响应体还没开始读
        HttpResponse<InputStream> upstream;
        try {
            upstream = upstreamClient.chatCompletions(jsonMapper.writeValueAsBytes(request));
        } catch (HttpTimeoutException e) {
            writeError(response, 504, "upstream_timeout", "Upstream did not respond in time");
            finish(stats.end(Outcome.UPSTREAM_TIMEOUT, 504));
            return;
        } catch (IOException e) {
            writeError(response, 502, "upstream_unavailable", "Cannot reach upstream: " + describe(e));
            finish(stats.end(Outcome.UPSTREAM_UNAVAILABLE, 502));
            return;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            writeError(response, 503, "service_unavailable", "Gateway is shutting down");
            finish(stats.end(Outcome.UPSTREAM_UNAVAILABLE, 503));
            return;
        }

        // 3. 把响应体转给客户端。try-with-resources 保证上游连接一定被关闭：
        //    正常读完会关；客户端中途断开时提前关，等于主动掐断上游，不再为没人看的输出付钱
        try (InputStream upstreamBody = upstream.body()) {
            int status = upstream.statusCode();
            if (status != 200) {
                // 上游报错（限流 429、鉴权 401 等）：状态码和错误体原样透传，让客户端知道发生了什么
                relayWhole(upstreamBody, upstream, response, stats);
                finish(stats.end(Outcome.UPSTREAM_ERROR_STATUS, status));
            } else if (stats.stream) {
                finish(stats.end(relayStream(upstreamBody, response, stats), 200));
            } else {
                relayWhole(upstreamBody, upstream, response, stats);
                finish(stats.end(Outcome.OK, 200));
            }
        }
    }

    /** 非流式：读完整个响应体再一次性写回。响应体很小，全读进内存没问题。 */
    private void relayWhole(InputStream upstreamBody, HttpResponse<InputStream> upstream,
                            HttpServletResponse response, RequestStats stats) throws IOException {
        byte[] bytes = upstreamBody.readAllBytes();
        stats.usage = extractUsage(bytes);
        response.setStatus(upstream.statusCode());
        response.setContentType(upstream.headers().firstValue("Content-Type").orElse("application/json"));
        response.getOutputStream().write(bytes);
    }

    /**
     * 流式：按行读上游的 SSE，每读一行就写给客户端，遇到空行（一个事件结束）就 flush。
     *
     * 读和写分开 try：读失败说明上游断了，写失败说明客户端断了，两种情况要区分开记录。
     * 注意：此时状态码 200 已经发出去，出错也没法再改状态码了，只能结束这个流。
     */
    private Outcome relayStream(InputStream upstreamBody, HttpServletResponse response,
                                RequestStats stats) throws IOException {
        response.setStatus(200);
        response.setContentType("text/event-stream");
        response.setCharacterEncoding("UTF-8");
        response.setHeader("Cache-Control", "no-cache");
        response.setHeader("X-Accel-Buffering", "no"); // 告诉前面的 Nginx 之类不要缓冲
        OutputStream out = response.getOutputStream();
        BufferedReader reader = new BufferedReader(new InputStreamReader(upstreamBody, StandardCharsets.UTF_8));

        while (true) {
            String line;
            try {
                line = reader.readLine();
            } catch (IOException e) {
                log.warn("upstream stream broke: {}", e.getMessage());
                return Outcome.UPSTREAM_BROKEN;
            }
            if (line == null) {
                return Outcome.OK; // 上游正常结束
            }
            stats.observeSseLine(line, this);
            try {
                out.write(line.getBytes(StandardCharsets.UTF_8));
                out.write('\n');
                if (line.isEmpty()) {
                    out.flush(); // 一个事件写完，马上推给客户端
                }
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

    private void writeError(HttpServletResponse response, int status, String type, String message) throws IOException {
        // 错误体沿用 OpenAI 的格式，这样客户端 SDK 能正常解析
        ObjectNode root = jsonMapper.createObjectNode();
        ObjectNode error = root.putObject("error");
        error.put("message", message);
        error.put("type", type);
        error.putNull("code");
        response.setStatus(status);
        response.setContentType("application/json");
        response.getOutputStream().write(jsonMapper.writeValueAsBytes(root));
    }

    private void finish(RequestStats stats) {
        log.info("chat.completions model={} stream={} status={} outcome={} ttft_ms={} total_ms={} usage={}",
                stats.model, stats.stream, stats.status, stats.outcome,
                stats.ttftMillis(), stats.totalMillis(), stats.usage);
    }

    /** 记录单个请求的耗时和用量。P4 接监控时，这些数据会上报成指标。 */
    static final class RequestStats {
        final long startNanos = System.nanoTime();
        long firstTokenNanos = -1;
        long endNanos;
        String model = "";
        boolean stream;
        int status;
        Outcome outcome;
        JsonNode usage;

        void observeSseLine(String line, ChatCompletionController owner) {
            if (!line.startsWith("data:")) {
                return;
            }
            // TTFT：第一个带非空内容的 chunk 到达的时间（第一个 chunk 通常只有 role，不算）
            if (firstTokenNanos < 0 && line.contains("\"content\":\"") && !line.contains("\"content\":\"\"")) {
                firstTokenNanos = System.nanoTime();
            }
            // 最后一个 chunk 带 usage，解析出来用于计费
            if (line.contains("\"usage\"")) {
                JsonNode parsed = owner.extractUsage(line.substring(5).trim().getBytes(StandardCharsets.UTF_8));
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
