package com.sean.llm_gateway.provider;

import java.net.URI;
import java.net.http.HttpRequest;
import java.util.ArrayList;
import java.util.List;

import org.springframework.stereotype.Component;

import com.sean.llm_gateway.sse.SseEvent;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * Anthropic（Claude）Messages API 的适配器：OpenAI 格式 ⇄ Anthropic 格式双向翻译。
 *
 * 两边主要差异：
 * - system 提示词：OpenAI 是一条 role=system 的消息；Anthropic 是顶层的 system 字段
 * - max_tokens：OpenAI 可不填；Anthropic 必填
 * - 鉴权头：OpenAI 用 Authorization: Bearer；Anthropic 用 x-api-key + anthropic-version
 * - 流式事件：OpenAI 只有一种 chunk；Anthropic 有 message_start / content_block_delta /
 *   message_delta / message_stop 等多种事件，用量分散在 message_start 和 message_delta 里
 *
 * 目前只支持纯文本对话；工具调用、图片等功能在请求阶段就返回 400，不会悄悄丢掉。
 */
@Component
public class AnthropicAdapter implements ProviderAdapter {

    static final String API_VERSION = "2023-06-01";
    static final int DEFAULT_MAX_TOKENS = 1024;

    private final JsonMapper jsonMapper;

    public AnthropicAdapter(JsonMapper jsonMapper) {
        this.jsonMapper = jsonMapper;
    }

    @Override
    public ProviderType type() {
        return ProviderType.ANTHROPIC;
    }

    // ---------------------------------------------------------------- 请求：OpenAI → Anthropic

    @Override
    public HttpRequest.Builder buildRequest(ObjectNode req, ResolvedRoute route, boolean stream) {
        rejectUnsupported(req);

        ObjectNode out = jsonMapper.createObjectNode();
        out.put("model", route.upstreamModel());
        out.put("max_tokens", maxTokens(req));

        StringBuilder system = new StringBuilder();
        ArrayNode messages = out.putArray("messages");
        JsonNode inMessages = req.get("messages");
        if (inMessages == null || !inMessages.isArray() || inMessages.isEmpty()) {
            throw new InvalidRequestException("'messages' must be a non-empty array");
        }
        for (JsonNode message : inMessages) {
            String role = message.path("role").asString("");
            switch (role) {
                case "system", "developer" -> {
                    if (!system.isEmpty()) {
                        system.append("\n\n");
                    }
                    system.append(plainText(message.get("content")));
                }
                case "user", "assistant" -> {
                    ObjectNode converted = messages.addObject();
                    converted.put("role", role);
                    converted.set("content", convertContent(message.get("content")));
                }
                default -> throw new InvalidRequestException(
                        "Message role '" + role + "' is not supported for Anthropic models yet");
            }
        }
        if (messages.isEmpty()) {
            throw new InvalidRequestException("At least one user or assistant message is required");
        }
        if (!system.isEmpty()) {
            out.put("system", system.toString());
        }

        JsonNode temperature = req.get("temperature");
        if (temperature != null && temperature.isNumber()) {
            // OpenAI 的取值范围是 0~2，Anthropic 是 0~1，超出部分截断
            out.put("temperature", Math.min(1.0, temperature.asDouble()));
        }
        JsonNode topP = req.get("top_p");
        if (topP != null && topP.isNumber()) {
            out.put("top_p", topP.asDouble());
        }
        JsonNode stop = req.get("stop");
        if (stop != null && !stop.isNull()) {
            ArrayNode sequences = out.putArray("stop_sequences");
            if (stop.isString()) {
                sequences.add(stop.asString());
            } else {
                stop.forEach(s -> sequences.add(s.asString()));
            }
        }
        if (stream) {
            out.put("stream", true);
        }

        return HttpRequest.newBuilder(URI.create(route.provider().baseUrl() + "/v1/messages"))
                .header("Content-Type", "application/json")
                .header("x-api-key", route.provider().apiKey() == null ? "" : route.provider().apiKey())
                .header("anthropic-version", API_VERSION)
                .POST(HttpRequest.BodyPublishers.ofByteArray(jsonMapper.writeValueAsBytes(out)));
    }

    private static void rejectUnsupported(ObjectNode req) {
        if (req.has("tools") || req.has("functions")) {
            throw new InvalidRequestException("Tool calling is not supported for Anthropic models yet");
        }
        JsonNode n = req.get("n");
        if (n != null && n.asInt(1) != 1) {
            throw new InvalidRequestException("Anthropic models only support n=1");
        }
    }

    private static int maxTokens(ObjectNode req) {
        // 新版 OpenAI 用 max_completion_tokens，老版用 max_tokens，两个都认
        for (String field : List.of("max_completion_tokens", "max_tokens")) {
            JsonNode value = req.get(field);
            if (value != null && value.isIntegralNumber() && value.asInt() > 0) {
                return value.asInt();
            }
        }
        return DEFAULT_MAX_TOKENS;
    }

    /** content 可以是字符串，也可以是 [{type:text, text:...}] 数组；目前只接受文本。 */
    private JsonNode convertContent(JsonNode content) {
        if (content == null || content.isNull()) {
            throw new InvalidRequestException("Message content is required");
        }
        if (content.isString()) {
            return content;
        }
        if (!content.isArray()) {
            throw new InvalidRequestException("Message content must be a string or an array");
        }
        ArrayNode blocks = jsonMapper.createArrayNode();
        for (JsonNode part : content) {
            if (!"text".equals(part.path("type").asString(""))) {
                throw new InvalidRequestException(
                        "Content part type '" + part.path("type").asString("") + "' is not supported yet");
            }
            ObjectNode block = blocks.addObject();
            block.put("type", "text");
            block.put("text", part.path("text").asString(""));
        }
        return blocks;
    }

    private static String plainText(JsonNode content) {
        if (content == null || content.isNull()) {
            return "";
        }
        if (content.isString()) {
            return content.asString();
        }
        StringBuilder text = new StringBuilder();
        content.forEach(part -> text.append(part.path("text").asString("")));
        return text.toString();
    }

    // ---------------------------------------------------------------- 非流式响应：Anthropic → OpenAI

    @Override
    public byte[] toOpenAiResponse(byte[] upstreamBody, ResolvedRoute route) {
        JsonNode message = jsonMapper.readTree(upstreamBody);
        StringBuilder text = new StringBuilder();
        for (JsonNode block : message.path("content")) {
            if ("text".equals(block.path("type").asString(""))) {
                text.append(block.path("text").asString(""));
            }
        }

        ObjectNode out = jsonMapper.createObjectNode();
        out.put("id", message.path("id").asString(""));
        out.put("object", "chat.completion");
        out.put("created", System.currentTimeMillis() / 1000);
        out.put("model", route.alias());
        ObjectNode choice = out.putArray("choices").addObject();
        choice.put("index", 0);
        ObjectNode reply = choice.putObject("message");
        reply.put("role", "assistant");
        reply.put("content", text.toString());
        putFinishReason(choice, message.path("stop_reason").asString(null));

        JsonNode usage = message.path("usage");
        writeUsage(out, promptTokens(usage), usage.path("output_tokens").asInt(0));
        return jsonMapper.writeValueAsBytes(out);
    }

    /** Anthropic 的 input_tokens 不含缓存命中的部分，计费时要把缓存 token 加回来。 */
    private static int promptTokens(JsonNode usage) {
        return usage.path("input_tokens").asInt(0)
                + usage.path("cache_creation_input_tokens").asInt(0)
                + usage.path("cache_read_input_tokens").asInt(0);
    }

    private static String finishReason(String stopReason) {
        if (stopReason == null) {
            return null;
        }
        return switch (stopReason) {
            case "max_tokens" -> "length";
            case "tool_use" -> "tool_calls";
            case "refusal" -> "content_filter";
            default -> "stop"; // end_turn、stop_sequence 等
        };
    }

    private static void putFinishReason(ObjectNode choice, String stopReason) {
        String reason = finishReason(stopReason);
        if (reason == null) {
            choice.putNull("finish_reason");
        } else {
            choice.put("finish_reason", reason);
        }
    }

    private static void writeUsage(ObjectNode target, int prompt, int completion) {
        ObjectNode usage = target.putObject("usage");
        usage.put("prompt_tokens", prompt);
        usage.put("completion_tokens", completion);
        usage.put("total_tokens", prompt + completion);
    }

    // ---------------------------------------------------------------- 错误：Anthropic → OpenAI

    @Override
    public byte[] toOpenAiError(int status, byte[] upstreamBody) {
        String type = "upstream_error";
        String message = "Upstream returned HTTP " + status;
        try {
            JsonNode error = jsonMapper.readTree(upstreamBody).path("error");
            type = error.path("type").asString(type);
            message = error.path("message").asString(message);
        } catch (JacksonException ignored) {
            // 上游返回的不是 JSON（比如网关前面的 Nginx 报错页），用默认信息
        }
        ObjectNode root = jsonMapper.createObjectNode();
        ObjectNode error = root.putObject("error");
        error.put("message", message);
        error.put("type", type);
        error.putNull("code");
        return jsonMapper.writeValueAsBytes(root);
    }

    // ---------------------------------------------------------------- 流式：Anthropic 事件 → OpenAI chunk

    @Override
    public StreamTranslator newStreamTranslator(ResolvedRoute route) {
        return new AnthropicStreamTranslator(route.alias());
    }

    private final class AnthropicStreamTranslator implements StreamTranslator {

        private final String model;
        private final long created = System.currentTimeMillis() / 1000;
        private String id = "";
        private int promptTokens;
        private int completionTokens;
        private String stopReason;
        private boolean complete;

        AnthropicStreamTranslator(String model) {
            this.model = model;
        }

        @Override
        public List<String> translate(SseEvent event) {
            JsonNode data;
            try {
                data = jsonMapper.readTree(event.data());
            } catch (JacksonException e) {
                return List.of();
            }
            String type = data.path("type").asString("");
            List<String> out = new ArrayList<>(3);
            switch (type) {
                case "message_start" -> {
                    JsonNode message = data.path("message");
                    id = message.path("id").asString("");
                    promptTokens = promptTokens(message.path("usage"));
                    ObjectNode delta = jsonMapper.createObjectNode();
                    delta.put("role", "assistant");
                    delta.put("content", "");
                    out.add(chunk(delta, null));
                }
                case "content_block_delta" -> {
                    JsonNode delta = data.path("delta");
                    if ("text_delta".equals(delta.path("type").asString(""))) {
                        ObjectNode content = jsonMapper.createObjectNode();
                        content.put("content", delta.path("text").asString(""));
                        out.add(chunk(content, null));
                    }
                }
                case "message_delta" -> {
                    stopReason = data.path("delta").path("stop_reason").asString(stopReason);
                    completionTokens = data.path("usage").path("output_tokens").asInt(completionTokens);
                }
                case "message_stop" -> {
                    complete = true;
                    out.add(chunk(jsonMapper.createObjectNode(), finishReason(stopReason)));
                    out.add(usageChunk());
                    out.add("[DONE]");
                }
                case "error" -> {
                    // 流已经开始，状态码改不了，只能把错误作为一个事件发出去再结束
                    ObjectNode root = jsonMapper.createObjectNode();
                    root.set("error", data.path("error"));
                    out.add(jsonMapper.writeValueAsString(root));
                }
                default -> { } // ping、content_block_start、content_block_stop：OpenAI 里没有对应
            }
            return out;
        }

        @Override
        public boolean isComplete() {
            return complete;
        }

        private ObjectNode base() {
            ObjectNode chunk = jsonMapper.createObjectNode();
            chunk.put("id", id);
            chunk.put("object", "chat.completion.chunk");
            chunk.put("created", created);
            chunk.put("model", model);
            return chunk;
        }

        private String chunk(ObjectNode delta, String finishReason) {
            ObjectNode chunk = base();
            ObjectNode choice = chunk.putArray("choices").addObject();
            choice.put("index", 0);
            choice.set("delta", delta);
            if (finishReason == null) {
                choice.putNull("finish_reason");
            } else {
                choice.put("finish_reason", finishReason);
            }
            return jsonMapper.writeValueAsString(chunk);
        }

        private String usageChunk() {
            ObjectNode chunk = base();
            chunk.putArray("choices");
            writeUsage(chunk, promptTokens, completionTokens);
            return jsonMapper.writeValueAsString(chunk);
        }
    }
}
