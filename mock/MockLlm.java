import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.regex.Pattern;

/**
 * 假的大模型上游：模仿 OpenAI 的 /v1/chat/completions，支持流式和非流式。
 * 运行：java mock/MockLlm.java
 * 调参：java -Dttft=500 -Dinterval=100 -Dtokens=50 mock/MockLlm.java
 */
public class MockLlm {

    static final int PORT = Integer.getInteger("port", 9000);
    static final int TTFT_MS = Integer.getInteger("ttft", 300);        // 首 token 延迟
    static final int INTERVAL_MS = Integer.getInteger("interval", 50); // 每个 token 之间的间隔
    static final int TOKENS = Integer.getInteger("tokens", 20);        // 一共输出多少个 token
    static final int PROMPT_TOKENS = 10;                               // 简化：输入 token 数写死

    // 简化：不引入 JSON 库，用正则判断请求里是不是 "stream": true
    static final Pattern STREAM_TRUE = Pattern.compile("\"stream\"\\s*:\\s*true");

    public static void main(String[] args) throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress(PORT), 0);
        server.createContext("/v1/chat/completions", MockLlm::handle);
        // 每个请求一个虚拟线程，mock 自己不能成为压测瓶颈
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        server.start();
        System.out.printf("Mock LLM listening on :%d  ttft=%dms interval=%dms tokens=%d%n",
                PORT, TTFT_MS, INTERVAL_MS, TOKENS);
    }

    static void handle(HttpExchange ex) {
        try {
            if (!"POST".equals(ex.getRequestMethod())) {
                ex.sendResponseHeaders(405, -1);
                return;
            }
            String body = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            boolean stream = STREAM_TRUE.matcher(body).find();
            String id = "chatcmpl-mock-" + UUID.randomUUID();
            long created = System.currentTimeMillis() / 1000;

            sleep(TTFT_MS); // 模拟模型"思考"，也就是首 token 之前的等待
            if (stream) {
                streamResponse(ex, id, created);
            } else {
                normalResponse(ex, id, created);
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

    // 非流式：等全部生成完，一次性返回完整 JSON
    static void normalResponse(HttpExchange ex, String id, long created)
            throws IOException, InterruptedException {
        sleep((long) TOKENS * INTERVAL_MS);
        StringBuilder content = new StringBuilder();
        for (int i = 0; i < TOKENS; i++) {
            content.append("tok").append(i).append(' ');
        }
        String json = """
                {"id":"%s","object":"chat.completion","created":%d,"model":"mock-llm",\
                "choices":[{"index":0,"message":{"role":"assistant","content":"%s"},"finish_reason":"stop"}],\
                "usage":{"prompt_tokens":%d,"completion_tokens":%d,"total_tokens":%d}}"""
                .formatted(id, created, content, PROMPT_TOKENS, TOKENS, PROMPT_TOKENS + TOKENS);
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", "application/json");
        ex.sendResponseHeaders(200, bytes.length);
        ex.getResponseBody().write(bytes);
    }

    // 流式：SSE 格式，生成一个 token 就推一个
    static void streamResponse(HttpExchange ex, String id, long created)
            throws IOException, InterruptedException {
        ex.getResponseHeaders().set("Content-Type", "text/event-stream");
        ex.getResponseHeaders().set("Cache-Control", "no-cache");
        ex.sendResponseHeaders(200, 0); // 长度传 0 = chunked 传输：长度未知，边写边发
        OutputStream out = ex.getResponseBody();

        send(out, chunk(id, created, "{\"role\":\"assistant\",\"content\":\"\"}", null));
        for (int i = 0; i < TOKENS; i++) {
            if (i > 0) sleep(INTERVAL_MS);
            send(out, chunk(id, created, "{\"content\":\"tok" + i + " \"}", null));
        }
        send(out, chunk(id, created, "{}", "stop"));
        send(out, usageChunk(id, created));
        out.write("data: [DONE]\n\n".getBytes(StandardCharsets.UTF_8));
        out.flush();
    }

    // SSE 的一个事件 = "data: " + 内容 + 空行
    static void send(OutputStream out, String json) throws IOException {
        out.write(("data: " + json + "\n\n").getBytes(StandardCharsets.UTF_8));
        out.flush(); // 关键：立刻推出去，否则会攒在缓冲区里，流式就失效了
    }

    static String chunk(String id, long created, String delta, String finishReason) {
        String fr = finishReason == null ? "null" : "\"" + finishReason + "\"";
        return """
                {"id":"%s","object":"chat.completion.chunk","created":%d,"model":"mock-llm",\
                "choices":[{"index":0,"delta":%s,"finish_reason":%s}]}"""
                .formatted(id, created, delta, fr);
    }

    // 最后一块带 usage，网关后面靠它计费
    static String usageChunk(String id, long created) {
        return """
                {"id":"%s","object":"chat.completion.chunk","created":%d,"model":"mock-llm",\
                "choices":[],"usage":{"prompt_tokens":%d,"completion_tokens":%d,"total_tokens":%d}}"""
                .formatted(id, created, PROMPT_TOKENS, TOKENS, PROMPT_TOKENS + TOKENS);
    }

    static void sleep(long ms) throws InterruptedException {
        if (ms > 0) Thread.sleep(ms);
    }
}
