package com.sean.llm_gateway.upstream;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

import com.sean.llm_gateway.config.GatewayProperties;

import jakarta.annotation.PreDestroy;

/**
 * 负责把请求发给上游大模型厂商。
 *
 * 用 JDK 自带的 HttpClient，同步阻塞地调用 send()：
 * 调用方跑在虚拟线程上，阻塞等待时虚拟线程会被卸载，不占平台线程，
 * 所以这里不需要写回调或响应式代码。
 */
@Component
public class UpstreamClient {

    private final GatewayProperties.Upstream config;
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
    private final HttpClient httpClient;

    public UpstreamClient(GatewayProperties properties) {
        this.config = properties.upstream();
        // 整个应用共用一个 HttpClient：它内部有连接池，每次 new 会丢掉连接复用
        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(config.connectTimeout())
                .executor(executor)
                .build();
    }

    /**
     * 调用上游的 /chat/completions。
     *
     * 返回时只拿到了状态码和响应头，响应体是一个还没读的 InputStream：
     * 流式请求就是一边从它读、一边往客户端写。
     * 调用方必须关闭这个 InputStream；提前关闭会中断和上游的连接。
     */
    public HttpResponse<InputStream> chatCompletions(byte[] requestBody)
            throws IOException, InterruptedException {
        HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create(config.baseUrl() + "/chat/completions"))
                .timeout(config.firstByteTimeout())
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofByteArray(requestBody));
        if (StringUtils.hasText(config.apiKey())) {
            builder.header("Authorization", "Bearer " + config.apiKey());
        }
        return httpClient.send(builder.build(), HttpResponse.BodyHandlers.ofInputStream());
    }

    @PreDestroy
    void close() {
        httpClient.close();
        executor.close();
    }
}
