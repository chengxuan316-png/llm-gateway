import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.Executors;
import java.util.regex.Pattern;

/**
 * 假的大模型上游，同时模仿两种协议，流式和非流式都支持：
 *   POST /v1/chat/completions  OpenAI 格式
 *   POST /v1/messages          Anthropic（Claude）格式
 *
 * 运行：java mock/MockLlm.java
 * 调参：java -Dttft=500 -Dinterval=100 -Dtokens=50 mock/MockLlm.java
 * 故障注入：java -Dfail-rate=0.5 mock/MockLlm.java   （50% 的请求返回 500，用来演示熔断和失败切换）
 * 起第二个：java -Dport=9001 mock/MockLlm.java
 */
public class MockLlm {

    static final int PORT = Integer.getInteger("port", 9000);
    static final int TTFT_MS = Integer.getInteger("ttft", 300);        // 首 token 延迟
    static final int INTERVAL_MS = Integer.getInteger("interval", 50); // 每个 token 之间的间隔（ITL）
    static final int TOKENS = Integer.getInteger("tokens", 20);        // 一共输出多少个 token
    static final int PROMPT_TOKENS = 10;                               // 简化：输入 token 数写死
    static final double FAIL_RATE = Double.parseDouble(System.getProperty("fail-rate", "0")); // 返回 500 的概率

    // 简化：不引入 JSON 库，用正则判断请求里是不是 "stream": true
    static final Pattern STREAM_TRUE = Pattern.compile("\"stream\"\\s*:\\s*true");

    public static void main(String[] args) throws IOException {
        // JDK HttpServer 默认最多保留 200 个空闲长连接，多出来的会被悄悄关掉。
        // 高并发压测时，客户端（网关）会复用到这些已关闭的连接，报 "header parser received no bytes"。
        // 必须在创建 HttpServer 之前设置
        System.setProperty("sun.net.httpserver.maxIdleConnections", "20000");
        // 第二个参数是 TCP 的 accept 队列长度（backlog），0 表示用系统默认值（通常只有 50）
        HttpServer server = HttpServer.create(new InetSocketAddress(PORT), 4096);
        server.createContext("/v1/chat/completions", ex -> handle(ex, false));
        server.createContext("/v1/messages", ex -> handle(ex, true));
        // 每个请求一个虚拟线程，mock 自己不能成为压测瓶颈
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        server.start();
        System.out.printf("Mock LLM listening on :%d  ttft=%dms interval=%dms tokens=%d fail-rate=%.2f%n",
                PORT, TTFT_MS, INTERVAL_MS, TOKENS, FAIL_RATE);
    }

    static void handle(HttpExchange ex, boolean anthropic) {
        try {
            if (!"POST".equals(ex.getRequestMethod())) {
                ex.sendResponseHeaders(405, -1);
                return;
            }
            String body = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            boolean stream = STREAM_TRUE.matcher(body).find();
            if (ThreadLocalRandom.current().nextDouble() < FAIL_RATE) {
                byte[] error = (anthropic
                        ? "{\"type\":\"error\",\"error\":{\"type\":\"api_error\",\"message\":\"Injected failure\"}}"
                        : "{\"error\":{\"message\":\"Injected failure\",\"type\":\"server_error\",\"code\":null}}")
                        .getBytes(StandardCharsets.UTF_8);
                ex.getResponseHeaders().set("Content-Type", "application/json");
                ex.sendResponseHeaders(500, error.length);
                ex.getResponseBody().write(error);
                System.out.println("injected failure");
                return;
            }

            sleep(TTFT_MS); // 模拟模型"思考"，也就是首 token 之前的等待
            if (anthropic) {
                if (stream) anthropicStream(ex); else anthropicNormal(ex);
            } else {
                if (stream) openAiStream(ex); else openAiNormal(ex);
            }
        } catch (IOException e) {
            // 客户端中途断开时，往回写数据会抛 IOException
            System.out.println("client disconnected: " + e.getMessage());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            ex.close();
        }
    }

    // ============================================================ OpenAI 格式

    // 非流式：等全部生成完，一次性返回完整 JSON
    static void openAiNormal(HttpExchange ex) throws IOException, InterruptedException {
        sleep((long) TOKENS * INTERVAL_MS);
        String json = """
                {"id":"%s","object":"chat.completion","created":%d,"model":"mock-llm",\
                "choices":[{"index":0,"message":{"role":"assistant","content":"%s"},"finish_reason":"stop"}],\
                "usage":{"prompt_tokens":%d,"completion_tokens":%d,"total_tokens":%d}}"""
                .formatted(openAiId(), now(), fullText(), PROMPT_TOKENS, TOKENS, PROMPT_TOKENS + TOKENS);
        writeJson(ex, json);
    }

    // 流式：SSE 格式，生成一个 token 就推一个
    static void openAiStream(HttpExchange ex) throws IOException, InterruptedException {
        OutputStream out = startSse(ex);
        String id = openAiId();
        long created = now();

        send(out, null, chunk(id, created, "{\"role\":\"assistant\",\"content\":\"\"}", null));
        for (int i = 0; i < TOKENS; i++) {
            if (i > 0) sleep(INTERVAL_MS);
            send(out, null, chunk(id, created, "{\"content\":\"tok" + i + " \"}", null));
        }
        send(out, null, chunk(id, created, "{}", "stop"));
        // 最后一块带 usage，网关后面靠它计费
        send(out, null, """
                {"id":"%s","object":"chat.completion.chunk","created":%d,"model":"mock-llm",\
                "choices":[],"usage":{"prompt_tokens":%d,"completion_tokens":%d,"total_tokens":%d}}"""
                .formatted(id, created, PROMPT_TOKENS, TOKENS, PROMPT_TOKENS + TOKENS));
        send(out, null, "[DONE]");
    }

    static String chunk(String id, long created, String delta, String finishReason) {
        String fr = finishReason == null ? "null" : "\"" + finishReason + "\"";
        return """
                {"id":"%s","object":"chat.completion.chunk","created":%d,"model":"mock-llm",\
                "choices":[{"index":0,"delta":%s,"finish_reason":%s}]}"""
                .formatted(id, created, delta, fr);
    }

    // ============================================================ Anthropic 格式

    static void anthropicNormal(HttpExchange ex) throws IOException, InterruptedException {
        sleep((long) TOKENS * INTERVAL_MS);
        String json = """
                {"id":"%s","type":"message","role":"assistant","model":"mock-claude",\
                "content":[{"type":"text","text":"%s"}],"stop_reason":"end_turn","stop_sequence":null,\
                "usage":{"input_tokens":%d,"output_tokens":%d}}"""
                .formatted(anthropicId(), fullText(), PROMPT_TOKENS, TOKENS);
        writeJson(ex, json);
    }

    // Anthropic 的流式事件比 OpenAI 多：每个事件有 event: 类型行，用量分两次给
    static void anthropicStream(HttpExchange ex) throws IOException, InterruptedException {
        OutputStream out = startSse(ex);
        send(out, "message_start", """
                {"type":"message_start","message":{"id":"%s","type":"message","role":"assistant",\
                "model":"mock-claude","content":[],"stop_reason":null,"stop_sequence":null,\
                "usage":{"input_tokens":%d,"output_tokens":1}}}""".formatted(anthropicId(), PROMPT_TOKENS));
        send(out, "content_block_start",
                "{\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}");
        send(out, "ping", "{\"type\":\"ping\"}");
        for (int i = 0; i < TOKENS; i++) {
            if (i > 0) sleep(INTERVAL_MS);
            send(out, "content_block_delta", "{\"type\":\"content_block_delta\",\"index\":0,"
                    + "\"delta\":{\"type\":\"text_delta\",\"text\":\"tok" + i + " \"}}");
        }
        send(out, "content_block_stop", "{\"type\":\"content_block_stop\",\"index\":0}");
        send(out, "message_delta", "{\"type\":\"message_delta\","
                + "\"delta\":{\"stop_reason\":\"end_turn\",\"stop_sequence\":null},"
                + "\"usage\":{\"output_tokens\":" + TOKENS + "}}");
        send(out, "message_stop", "{\"type\":\"message_stop\"}");
    }

    // ============================================================ 公共工具

    static OutputStream startSse(HttpExchange ex) throws IOException {
        ex.getResponseHeaders().set("Content-Type", "text/event-stream");
        ex.getResponseHeaders().set("Cache-Control", "no-cache");
        ex.sendResponseHeaders(200, 0); // 长度传 0 = chunked 传输：长度未知，边写边发
        return ex.getResponseBody();
    }

    // SSE 的一个事件 = 可选的 "event: 类型" + "data: 内容" + 空行
    static void send(OutputStream out, String event, String data) throws IOException {
        String frame = (event == null ? "" : "event: " + event + "\n") + "data: " + data + "\n\n";
        out.write(frame.getBytes(StandardCharsets.UTF_8));
        out.flush(); // 关键：立刻推出去，否则会攒在缓冲区里，流式就失效了
    }

    static void writeJson(HttpExchange ex, String json) throws IOException {
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", "application/json");
        ex.sendResponseHeaders(200, bytes.length);
        ex.getResponseBody().write(bytes);
    }

    static String fullText() {
        StringBuilder content = new StringBuilder();
        for (int i = 0; i < TOKENS; i++) {
            content.append("tok").append(i).append(' ');
        }
        return content.toString();
    }

    static String openAiId() {
        return "chatcmpl-mock-" + UUID.randomUUID();
    }

    static String anthropicId() {
        return "msg_mock_" + UUID.randomUUID().toString().replace("-", "");
    }

    static long now() {
        return System.currentTimeMillis() / 1000;
    }

    static void sleep(long ms) throws InterruptedException {
        if (ms > 0) Thread.sleep(ms);
    }
}
