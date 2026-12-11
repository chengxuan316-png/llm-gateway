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
    void fieldsAModelRejectsAreDroppedAndDefaultsFilled() throws Exception {
        post("{\"model\":\"claude-strict\",\"temperature\":0.2,\"messages\":[{\"role\":\"user\",\"content\":\"x\"}]}");

        JsonNode sent = json.readTree(upstream.lastRequestBody);
        assertThat(sent.has("temperature")).isFalse();             // drop-fields
        assertThat(sent.get("max_tokens").asInt()).isEqualTo(321); // request-defaults，在翻译之前生效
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
        HttpResponse<String> functions = post(
                "{\"model\":\"claude-test\",\"functions\":[],\"messages\":[{\"role\":\"user\",\"content\":\"x\"}]}");
        HttpResponse<String> image = post("""
                {"model":"claude-test","messages":[{"role":"user","content":[
                  {"type":"image_url","image_url":{"url":"http://x/y.png"}}]}]}""");
        HttpResponse<String> toolWithoutId = post(
                "{\"model\":\"claude-test\",\"messages\":[{\"role\":\"tool\",\"content\":\"x\"}]}");
        HttpResponse<String> badArguments = post("""
                {"model":"claude-test","messages":[{"role":"user","content":"x"},
                  {"role":"assistant","content":null,"tool_calls":[
                    {"id":"c1","type":"function","function":{"name":"f","arguments":"not json"}}]}]}""");

        assertThat(functions.statusCode()).isEqualTo(400);
        assertThat(image.statusCode()).isEqualTo(400);
        assertThat(toolWithoutId.statusCode()).isEqualTo(400);
        assertThat(badArguments.statusCode()).isEqualTo(400);
        assertThat(upstream.lastRequestBody).isNull();
    }

    @Test
    void toolDefinitionsCallsAndResultsAreTranslatedToClaude() throws Exception {
        post("""
                {"model":"claude-test","tool_choice":"required","parallel_tool_calls":false,
                 "tools":[{"type":"function","function":{"name":"move_to_day","description":"Move places",
                   "parameters":{"type":"object","properties":{"day":{"type":"integer"}}}}},
                   {"type":"function","function":{"name":"plan"}}],
                 "messages":[
                   {"role":"system","content":"You plan trips."},
                   {"role":"user","content":"Senso-ji on day 2"},
                   {"role":"assistant","content":null,"tool_calls":[
                     {"id":"call_1","type":"function","function":{"name":"move_to_day","arguments":"{\\"day\\":2}"}},
                     {"id":"call_2","type":"function","function":{"name":"plan","arguments":"{}"}}]},
                   {"role":"tool","tool_call_id":"call_1","content":"{\\"ok\\":true}"},
                   {"role":"tool","tool_call_id":"call_2","content":"planned"},
                   {"role":"user","content":"thanks"}]}""");

        JsonNode sent = json.readTree(upstream.lastRequestBody);
        JsonNode tools = sent.get("tools");
        assertThat(tools).hasSize(2);
        assertThat(tools.get(0).get("name").asString()).isEqualTo("move_to_day");
        assertThat(tools.get(0).get("input_schema").get("properties").has("day")).isTrue();
        assertThat(tools.get(1).get("input_schema").get("type").asString()).isEqualTo("object"); // 没给参数也要有 schema
        assertThat(sent.get("tool_choice").get("type").asString()).isEqualTo("any");             // required → any
        assertThat(sent.get("tool_choice").get("disable_parallel_tool_use").asBoolean()).isTrue();

        JsonNode messages = sent.get("messages");
        assertThat(messages).hasSize(3); // user, assistant(tool_use ×2), user(两个 tool_result + 文字)
        JsonNode uses = messages.get(1).get("content");
        assertThat(uses.get(0).get("type").asString()).isEqualTo("tool_use");
        assertThat(uses.get(0).get("id").asString()).isEqualTo("call_1");
        assertThat(uses.get(0).get("input").get("day").asInt()).isEqualTo(2);                    // 字符串参数变成对象
        assertThat(uses.get(1).get("name").asString()).isEqualTo("plan");
        JsonNode results = messages.get(2);
        assertThat(results.get("role").asString()).isEqualTo("user");
        assertThat(results.get("content").get(0).get("type").asString()).isEqualTo("tool_result");
        assertThat(results.get("content").get(0).get("tool_use_id").asString()).isEqualTo("call_1");
        assertThat(results.get("content").get(1).get("tool_use_id").asString()).isEqualTo("call_2");
        assertThat(results.get("content").get(2).get("text").asString()).isEqualTo("thanks");
    }

    @Test
    void claudeToolUseComesBackAsOpenAiToolCalls() throws Exception {
        upstream.anthropicBody = """
                {"id":"msg_t","type":"message","role":"assistant","model":"claude-x",
                 "content":[{"type":"tool_use","id":"toolu_1","name":"move_to_day","input":{"poi_ids":["senso-ji"],"day":2}}],
                 "stop_reason":"tool_use","usage":{"input_tokens":20,"output_tokens":9}}""";

        HttpResponse<String> response = post("""
                {"model":"claude-test","tools":[{"type":"function","function":{"name":"move_to_day"}}],
                 "messages":[{"role":"user","content":"x"}]}""");

        JsonNode choice = json.readTree(response.body()).get("choices").get(0);
        assertThat(choice.get("finish_reason").asString()).isEqualTo("tool_calls");
        JsonNode message = choice.get("message");
        assertThat(message.get("content").isNull()).isTrue();
        JsonNode call = message.get("tool_calls").get(0);
        assertThat(call.get("id").asString()).isEqualTo("toolu_1");
        assertThat(call.get("type").asString()).isEqualTo("function");
        assertThat(call.get("function").get("name").asString()).isEqualTo("move_to_day");
        JsonNode arguments = json.readTree(call.get("function").get("arguments").asString()); // OpenAI 要的是字符串
        assertThat(arguments.get("day").asInt()).isEqualTo(2);
    }

    @Test
    void streamedToolUseBecomesOpenAiToolCallDeltas() throws Exception {
        upstream.anthropicEvents = List.of(
                new String[] {"message_start", "{\"type\":\"message_start\",\"message\":{\"id\":\"msg_s\","
                        + "\"usage\":{\"input_tokens\":20,\"output_tokens\":1}}}"},
                new String[] {"content_block_start", "{\"type\":\"content_block_start\",\"index\":0,"
                        + "\"content_block\":{\"type\":\"text\",\"text\":\"\"}}"},
                new String[] {"content_block_delta", "{\"type\":\"content_block_delta\",\"index\":0,"
                        + "\"delta\":{\"type\":\"text_delta\",\"text\":\"Moving it.\"}}"},
                new String[] {"content_block_stop", "{\"type\":\"content_block_stop\",\"index\":0}"},
                new String[] {"content_block_start", "{\"type\":\"content_block_start\",\"index\":1,"
                        + "\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_9\",\"name\":\"move_to_day\",\"input\":{}}}"},
                new String[] {"content_block_delta", "{\"type\":\"content_block_delta\",\"index\":1,"
                        + "\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"day\\\": \"}}"},
                new String[] {"content_block_delta", "{\"type\":\"content_block_delta\",\"index\":1,"
                        + "\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"2}\"}}"},
                new String[] {"content_block_stop", "{\"type\":\"content_block_stop\",\"index\":1}"},
                new String[] {"message_delta", "{\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\"},"
                        + "\"usage\":{\"output_tokens\":15}}"},
                new String[] {"message_stop", "{\"type\":\"message_stop\"}"});

        HttpResponse<String> response = post("""
                {"model":"claude-test","stream":true,"tools":[{"type":"function","function":{"name":"move_to_day"}}],
                 "messages":[{"role":"user","content":"x"}]}""");

        List<JsonNode> deltas = new ArrayList<>();
        String finish = null;
        for (String line : dataLines(response.body())) {
            if (line.equals("[DONE]")) {
                continue;
            }
            JsonNode choices = json.readTree(line).get("choices");
            if (choices.isEmpty()) {
                continue;
            }
            deltas.add(choices.get(0).get("delta"));
            if (!choices.get(0).get("finish_reason").isNull()) {
                finish = choices.get(0).get("finish_reason").asString();
            }
        }
        StringBuilder arguments = new StringBuilder();
        JsonNode first = null;
        for (JsonNode delta : deltas) {
            if (delta.has("tool_calls")) {
                JsonNode call = delta.get("tool_calls").get(0);
                assertThat(call.get("index").asInt()).isZero(); // 块序号是 1，工具调用序号是 0
                if (first == null) {
                    first = call;
                }
                arguments.append(call.get("function").path("arguments").asString(""));
            }
        }
        assertThat(first.get("id").asString()).isEqualTo("toolu_9");
        assertThat(first.get("function").get("name").asString()).isEqualTo("move_to_day");
        assertThat(json.readTree(arguments.toString()).get("day").asInt()).isEqualTo(2);
        assertThat(finish).isEqualTo("tool_calls");
        assertThat(response.body()).contains("Moving it.").endsWith("data: [DONE]\n\n");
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
