package com.sean.llm_gateway.api;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

/**
 * 测试用的假上游：行为可以在每个测试里调整，并记录下网关发来的请求，方便断言。
 */
class StubUpstream {

    static final String NON_STREAM_BODY = """
            {"id":"chatcmpl-1","object":"chat.completion","model":"stub",\
            "choices":[{"index":0,"message":{"role":"assistant","content":"hello"},"finish_reason":"stop"}],\
            "usage":{"prompt_tokens":3,"completion_tokens":1,"total_tokens":4}}""";

    private final HttpServer server;

    volatile int status;
    volatile int streamEvents;
    volatile long eventIntervalMs;
    volatile String lastRequestBody;
    volatile String lastAuthorization;
    final AtomicBoolean sawClientDisconnect = new AtomicBoolean();

    private StubUpstream(HttpServer server) {
        this.server = server;
        reset();
    }

    static StubUpstream start() {
        try {
            HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
            StubUpstream stub = new StubUpstream(server);
            server.createContext("/v1/chat/completions", stub::handle);
            server.start();
            return stub;
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    String baseUrl() {
        return "http://127.0.0.1:" + server.getAddress().getPort() + "/v1";
    }

    void reset() {
        status = 200;
        streamEvents = 3;
        eventIntervalMs = 0;
        lastRequestBody = null;
        lastAuthorization = null;
        sawClientDisconnect.set(false);
    }

    void stop() {
        server.stop(0);
    }

    private void handle(HttpExchange ex) {
        try (ex) {
            lastRequestBody = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            lastAuthorization = ex.getRequestHeaders().getFirst("Authorization");
            if (status != 200) {
                byte[] error = """
                        {"error":{"message":"Rate limit reached","type":"rate_limit_error","code":null}}"""
                        .getBytes(StandardCharsets.UTF_8);
                ex.getResponseHeaders().set("Content-Type", "application/json");
                ex.sendResponseHeaders(status, error.length);
                ex.getResponseBody().write(error);
            } else if (lastRequestBody.replace(" ", "").contains("\"stream\":true")) {
                stream(ex);
            } else {
                byte[] bytes = NON_STREAM_BODY.getBytes(StandardCharsets.UTF_8);
                ex.getResponseHeaders().set("Content-Type", "application/json");
                ex.sendResponseHeaders(200, bytes.length);
                ex.getResponseBody().write(bytes);
            }
        } catch (IOException e) {
            sawClientDisconnect.set(true);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void stream(HttpExchange ex) throws IOException, InterruptedException {
        ex.getResponseHeaders().set("Content-Type", "text/event-stream");
        ex.sendResponseHeaders(200, 0);
        OutputStream out = ex.getResponseBody();
        for (int i = 0; i < streamEvents; i++) {
            if (eventIntervalMs > 0) {
                Thread.sleep(eventIntervalMs);
            }
            write(out, "{\"choices\":[{\"index\":0,\"delta\":{\"content\":\"tok" + i + "\"}}]}");
        }
        write(out, "{\"choices\":[],\"usage\":{\"prompt_tokens\":3,\"completion_tokens\":"
                + streamEvents + ",\"total_tokens\":" + (3 + streamEvents) + "}}");
        write(out, "[DONE]");
    }

    private static void write(OutputStream out, String data) throws IOException {
        out.write(("data: " + data + "\n\n").getBytes(StandardCharsets.UTF_8));
        out.flush();
    }
}
