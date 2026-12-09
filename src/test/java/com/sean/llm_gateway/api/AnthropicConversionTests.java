package com.sean.llm_gateway.api;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;

import tools.jackson.databind.JsonNode;

/**
 * 客户端用 OpenAI 格式调 claude-test，验证网关和 Anthropic 协议的上游之间双向翻译是否正确。
 */
class AnthropicConversionTests extends GatewayTestSupport {

    @Test
    void requestIsTranslatedToMessagesApi() throws Exception {
        post("""
                {"model":"claude-test","temperature":1.5,"stop":"END",
                 "messages":[
                   {"role":"system","content":"Be brief."},
                   {"role":"user","content":[{"type":"text","text":"Hi"}]},
                   {"role":"assistant","content":"Hello"},
                   {"role":"user","content":"Bye"}]}""");

        assertThat(upstream.lastPath).isEqualTo("/v1/messages");
        assertThat(upstream.lastHeaders.getFirst("x-api-key")).isEqualTo("sk-ant-secret");
        assertThat(upstream.lastHeaders.getFirst("anthropic-version")).isEqualTo("2023-06-01");
        assertThat(upstream.lastHeaders.getFirst("Authorization")).isNull();

        JsonNode sent = json.readTree(upstream.lastRequestBody);
        assertThat(sent.get("model").asString()).isEqualTo("upstream-claude");
        assertThat(sent.get("system").asString()).isEqualTo("Be brief.");        // system 提到了顶层
        assertThat(sent.get("max_tokens").asInt()).isEqualTo(1024);              // 没传就用默认值
        assertThat(sent.get("temperature").asDouble()).isEqualTo(1.0);           // 1.5 被截到 Anthropic 的上限
        assertThat(sent.get("stop_sequences").get(0).asString()).isEqualTo("END");
        JsonNode messages = sent.get("messages");
        assertThat(messages).hasSize(3);                                         // system 不再是一条消息
        assertThat(messages.get(0).get("content").get(0).get("text").asString()).isEqualTo("Hi");
        assertThat(messages.get(1).get("role").asString()).isEqualTo("assistant");
    }

    @Test
    void maxCompletionTokensIsHonoured() throws Exception {
        post("{\"model\":\"claude-test\",\"max_completion_tokens\":77,\"messages\":[{\"role\":\"user\",\"content\":\"x\"}]}");

        assertThat(json.readTree(upstream.lastRequestBody).get("max_tokens").asInt()).isEqualTo(77);
    }

    @Test
    void nonStreamResponseIsTranslatedToChatCompletion() throws Exception {
        HttpResponse<String> response =
                post("{\"model\":\"claude-test\",\"messages\":[{\"role\":\"user\",\"content\":\"x\"}]}");

        assertThat(response.statusCode()).isEqualTo(200);
        JsonNode body = json.readTree(response.body());
        assertThat(body.get("object").asString()).isEqualTo("chat.completion");
        assertThat(body.get("model").asString()).isEqualTo("claude-test");
        JsonNode choice = body.get("choices").get(0);
        assertThat(choice.get("message").get("content").asString()).isEqualTo("Hello world"); // 多个文本块拼起来
        assertThat(choice.get("finish_reason").asString()).isEqualTo("length");               // max_tokens → length
        JsonNode usage = body.get("usage");
        assertThat(usage.get("prompt_tokens").asInt()).isEqualTo(12);                         // 7 + 缓存命中的 5
        assertThat(usage.get("completion_tokens").asInt()).isEqualTo(2);
        assertThat(usage.get("total_tokens").asInt()).isEqualTo(14);
    }

    @Test
    void streamIsTranslatedToOpenAiChunks() throws Exception {
        HttpResponse<String> response = post(
                "{\"model\":\"claude-test\",\"stream\":true,\"messages\":[{\"role\":\"user\",\"content\":\"x\"}]}");

        assertThat(json.readTree(upstream.lastRequestBody).get("stream").asBoolean()).isTrue();
        List<String> data = dataLines(response.body());
        // role chunk + 3 个内容 chunk + 结束 chunk + usage chunk + [DONE]；ping 等事件被丢掉
        assertThat(data).hasSize(7);
        assertThat(data.get(0)).contains("\"role\":\"assistant\"");
        assertThat(json.readTree(data.get(1)).get("choices").get(0).get("delta").get("content").asString())
                .isEqualTo("tok0");
        assertThat(json.readTree(data.get(4)).get("choices").get(0).get("finish_reason").asString())
                .isEqualTo("stop");
        JsonNode usage = json.readTree(data.get(5)).get("usage");
        assertThat(usage.get("prompt_tokens").asInt()).isEqualTo(7);
        assertThat(usage.get("completion_tokens").asInt()).isEqualTo(3);
        assertThat(data.get(6)).isEqualTo("[DONE]");
        assertThat(response.body()).doesNotContain("event:"); // 客户端看到的是纯 OpenAI 格式
    }

    @Test
    void truncatedAnthropicStreamIsNotTerminatedWithDone() throws Exception {
        upstream.truncateStream = true;

        HttpResponse<String> response = post(
                "{\"model\":\"claude-test\",\"stream\":true,\"messages\":[{\"role\":\"user\",\"content\":\"x\"}]}");

        assertThat(response.body()).contains("tok2").doesNotContain("[DONE]");
    }

    @Test
    void anthropicErrorIsTranslatedToOpenAiFormat() throws Exception {
        upstream.status = 529;

        HttpResponse<String> response =
                post("{\"model\":\"claude-test\",\"messages\":[{\"role\":\"user\",\"content\":\"x\"}]}");

        assertThat(response.statusCode()).isEqualTo(529);
        JsonNode error = json.readTree(response.body()).get("error");
        assertThat(error.get("type").asString()).isEqualTo("overloaded_error");
        assertThat(error.get("message").asString()).isEqualTo("Overloaded");
    }

    @Test
    void unsupportedFeaturesAreRejectedBeforeCallingUpstream() throws Exception {
        HttpResponse<String> tools = post(
                "{\"model\":\"claude-test\",\"tools\":[],\"messages\":[{\"role\":\"user\",\"content\":\"x\"}]}");
        HttpResponse<String> image = post("""
                {"model":"claude-test","messages":[{"role":"user","content":[
                  {"type":"image_url","image_url":{"url":"http://x/y.png"}}]}]}""");
        HttpResponse<String> toolRole = post(
                "{\"model\":\"claude-test\",\"messages\":[{\"role\":\"tool\",\"content\":\"x\"}]}");

        assertThat(tools.statusCode()).isEqualTo(400);
        assertThat(image.statusCode()).isEqualTo(400);
        assertThat(toolRole.statusCode()).isEqualTo(400);
        assertThat(upstream.lastRequestBody).isNull();
    }

    private static List<String> dataLines(String sseBody) {
        List<String> data = new ArrayList<>();
        for (String line : sseBody.split("\n")) {
            if (line.startsWith("data: ")) {
                data.add(line.substring("data: ".length()));
            }
        }
        return data;
    }
}
