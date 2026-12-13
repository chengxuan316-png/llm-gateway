package com.sean.llm_gateway.api;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

/**
 * 测试用的假上游，同时提供 OpenAI（/v1/chat/completions）和 Anthropic（/v1/messages）两种接口。
 * 行为可以在每个测试里调整，并记录下网关发来的请求，方便断言。
 */
class StubUpstream {

    static final String OPENAI_BODY = """
            {"id":"chatcmpl-1","object":"chat.completion","model":"stub",\
            "choices":[{"index":0,"message":{"role":"assistant","content":"hello"},"finish_reason":"stop"}],\
            "usage":{"prompt_tokens":3,"completion_tokens":1,"total_tokens":4}}""";

    static final String ANTHROPIC_BODY = """
            {"id":"msg_1","type":"message","role":"assistant","model":"claude-x",\
            "content":[{"type":"text","text":"Hello"},{"type":"text","text":" world"}],\
            "stop_reason":"max_tokens","stop_sequence":null,\
            "usage":{"input_tokens":7,"cache_read_input_tokens":5,"output_tokens":2}}""";

    private final HttpServer server;

    volatile int status;
    /** 只对 Anthropic 接口生效的状态码，0 表示和 status 一样。用来测"Anthropic 挂了、OpenAI 正常"的跨协议切换 */
    volatile int anthropicStatus;
    volatile int streamEvents;
    volatile long eventIntervalMs;
    volatile boolean truncateStream;
    /** 回 200 和 SSE 响应头之后，不发任何事件就断开 */
    volatile boolean breakBeforeFirstEvent;
    /** 只发一个只有 role 的开场 chunk 就断开：仍然算"第一个有效事件之前" */
    volatile boolean breakAfterRoleChunk;
    /** 回 200 和 SSE 响应头之后，沉默这么久（毫秒）再继续：模拟"连着但不出字"的上游 */
    volatile long silenceAfterHeadersMs;
    /** 发出第一个 token 之后沉默这么久（毫秒） */
    volatile long silenceAfterFirstTokenMs;
    /** Anthropic 流式：message_start 之后只发 ping（每 200 毫秒一个），持续这么久（毫秒），一个字都不出 */
    volatile long pingOnlyForMs;
    /** 非流式：发完响应头和半个响应体之后沉默这么久（毫秒） */
    volatile long bodyStallMs;
    /** 非空时，Anthropic 非流式接口返回这个响应体（比如带 tool_use 块的回复） */
    volatile String anthropicBody;
    /** 非空时，Anthropic 流式接口按顺序发这些 [事件名, data] */
    volatile List<String[]> anthropicEvents;
    volatile String lastPath;
    volatile String lastRequestBody;
    volatile Headers lastHeaders;
    final AtomicBoolean sawClientDisconnect = new AtomicBoolean();
    final AtomicInteger requestCount = new AtomicInteger();
    /** 设了就在回响应之前一直等它（模拟上游不响应），测试结束前 countDown 放行 */
    volatile java.util.concurrent.CountDownLatch hold;
    /** 正被 hold 住的请求数 */
    final AtomicInteger held = new AtomicInteger();

    private StubUpstream(HttpServer server) {
        this.server = server;
        reset();
    }

    static StubUpstream start() {
        try {
            HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
            StubUpstream stub = new StubUpstream(server);
            server.createContext("/v1/chat/completions", ex -> stub.handle(ex, false));
            server.createContext("/v1/messages", ex -> stub.handle(ex, true));
            server.start();
            return stub;
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    /** 不带 /v1 的根地址：OpenAI 类型的 provider 要自己在后面加 /v1 */
    String rootUrl() {
        return "http://127.0.0.1:" + server.getAddress().getPort();
    }

    void reset() {
        status = 200;
        anthropicStatus = 0;
        streamEvents = 3;
        eventIntervalMs = 0;
        truncateStream = false;
        breakBeforeFirstEvent = false;
        breakAfterRoleChunk = false;
        anthropicBody = null;
        anthropicEvents = null;
        silenceAfterHeadersMs = 0;
        silenceAfterFirstTokenMs = 0;
        bodyStallMs = 0;
        pingOnlyForMs = 0;
        lastPath = null;
        lastRequestBody = null;
        lastHeaders = null;
        sawClientDisconnect.set(false);
        requestCount.set(0);
        java.util.concurrent.CountDownLatch h = hold;
        hold = null;
        if (h != null) {
            h.countDown();
        }
    }

    void stop() {
        server.stop(0);
    }

    private void handle(HttpExchange ex, boolean anthropic) {
        try (ex) {
            requestCount.incrementAndGet();
            lastPath = ex.getRequestURI().getPath();
            lastRequestBody = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            lastHeaders = ex.getRequestHeaders();
            java.util.concurrent.CountDownLatch h = hold;
            if (h != null) {
                held.incrementAndGet();
                try {
                    h.await(30, java.util.concurrent.TimeUnit.SECONDS);
                } finally {
                    held.decrementAndGet();
                }
            }
            boolean stream = lastRequestBody.replace(" ", "").contains("\"stream\":true");
            int status = anthropic && anthropicStatus != 0 ? anthropicStatus : this.status;
            if (status != 200) {
                writeJson(ex, status, anthropic
                        ? "{\"type\":\"error\",\"error\":{\"type\":\"overloaded_error\",\"message\":\"Overloaded\"}}"
                        : "{\"error\":{\"message\":\"Rate limit reached\",\"type\":\"rate_limit_error\",\"code\":null}}");
            } else if (stream && anthropic) {
                anthropicStream(ex);
            } else if (stream) {
                openAiStream(ex);
            } else if (bodyStallMs > 0) {
                ex.getResponseHeaders().set("Content-Type", "application/json");
                ex.sendResponseHeaders(200, 0);
                OutputStream out = ex.getResponseBody();
                out.write(OPENAI_BODY.substring(0, OPENAI_BODY.length() / 2).getBytes(StandardCharsets.UTF_8));
                out.flush();
                Thread.sleep(bodyStallMs);
            } else {
                writeJson(ex, 200, anthropic ? (anthropicBody != null ? anthropicBody : ANTHROPIC_BODY) : OPENAI_BODY);
            }
        } catch (IOException e) {
            sawClientDisconnect.set(true);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void openAiStream(HttpExchange ex) throws IOException, InterruptedException {
        OutputStream out = startSse(ex);
        if (silenceAfterHeadersMs > 0) {
            out.flush();
            Thread.sleep(silenceAfterHeadersMs);
        }
        if (breakBeforeFirstEvent) {
            return; // 响应头已发出，连接随 try-with-resources 关闭，一个事件都没有
        }
        if (breakAfterRoleChunk) {
            write(out, null, "{\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"\"}}]}");
            return;
        }
        for (int i = 0; i < streamEvents; i++) {
            pause();
            write(out, null, "{\"choices\":[{\"index\":0,\"delta\":{\"content\":\"tok" + i + "\"}}]}");
            if (i == 0 && silenceAfterFirstTokenMs > 0) {
                Thread.sleep(silenceAfterFirstTokenMs);
            }
        }
        write(out, null, "{\"choices\":[],\"usage\":{\"prompt_tokens\":3,\"completion_tokens\":"
                + streamEvents + ",\"total_tokens\":" + (3 + streamEvents) + "}}");
        if (!truncateStream) {
            write(out, null, "[DONE]");
        }
    }

    private void anthropicStream(HttpExchange ex) throws IOException, InterruptedException {
        OutputStream out = startSse(ex);
        if (pingOnlyForMs > 0) {
            write(out, "message_start", "{\"type\":\"message_start\",\"message\":{\"id\":\"msg_p\","
                    + "\"usage\":{\"input_tokens\":7,\"output_tokens\":1}}}");
            long until = System.currentTimeMillis() + pingOnlyForMs;
            while (System.currentTimeMillis() < until) {
                Thread.sleep(200);
                write(out, "ping", "{\"type\":\"ping\"}"); // 网关断开后这里会抛 IOException
            }
            return;
        }
        if (anthropicEvents != null) {
            for (String[] event : anthropicEvents) {
                write(out, event[0], event[1]);
            }
            return;
        }
        write(out, "message_start", "{\"type\":\"message_start\",\"message\":{\"id\":\"msg_s\",\"type\":\"message\","
                + "\"role\":\"assistant\",\"content\":[],\"usage\":{\"input_tokens\":7,\"output_tokens\":1}}}");
        write(out, "content_block_start",
                "{\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}");
        write(out, "ping", "{\"type\":\"ping\"}");
        for (int i = 0; i < streamEvents; i++) {
            pause();
            write(out, "content_block_delta", "{\"type\":\"content_block_delta\",\"index\":0,"
                    + "\"delta\":{\"type\":\"text_delta\",\"text\":\"tok" + i + "\"}}");
        }
        if (truncateStream) {
            return; // 模拟上游中途断掉：没有 message_delta 和 message_stop
        }
        write(out, "content_block_stop", "{\"type\":\"content_block_stop\",\"index\":0}");
        write(out, "message_delta", "{\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},"
                + "\"usage\":{\"output_tokens\":" + streamEvents + "}}");
        write(out, "message_stop", "{\"type\":\"message_stop\"}");
    }

    private void pause() throws InterruptedException {
        if (eventIntervalMs > 0) {
            Thread.sleep(eventIntervalMs);
        }
    }

    private static OutputStream startSse(HttpExchange ex) throws IOException {
        ex.getResponseHeaders().set("Content-Type", "text/event-stream");
        ex.sendResponseHeaders(200, 0);
        return ex.getResponseBody();
    }

    private static void writeJson(HttpExchange ex, int status, String json) throws IOException {
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", "application/json");
        ex.sendResponseHeaders(status, bytes.length);
        ex.getResponseBody().write(bytes);
    }

    private static void write(OutputStream out, String event, String data) throws IOException {
        String frame = (event == null ? "" : "event: " + event + "\n") + "data: " + data + "\n\n";
        out.write(frame.getBytes(StandardCharsets.UTF_8));
        out.flush();
    }
}
