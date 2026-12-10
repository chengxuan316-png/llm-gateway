package com.sean.llm_gateway.provider;

import java.net.URI;
import java.net.http.HttpRequest;
import java.util.List;

import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

import com.sean.llm_gateway.sse.SseEvent;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * OpenAI 协议的上游（OpenAI 本身、DeepSeek 等兼容厂商）：格式本来就一致，基本原样透传。
 * 只做三件事：把模型名换成上游的真实模型名；流式请求要求上游返回 usage；
 * 按上游的要求统一输出上限的字段名（max_tokens / max_completion_tokens）。
 */
@Component
public class OpenAiAdapter implements ProviderAdapter {

    private final JsonMapper jsonMapper;

    public OpenAiAdapter(JsonMapper jsonMapper) {
        this.jsonMapper = jsonMapper;
    }

    @Override
    public ProviderType type() {
        return ProviderType.OPENAI;
    }

    @Override
    public HttpRequest.Builder buildRequest(ObjectNode openAiRequest, ResolvedRoute route, boolean stream) {
        ObjectNode request = upstreamBody(openAiRequest, route, stream);
        HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create(route.provider().baseUrl() + "/chat/completions"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofByteArray(jsonMapper.writeValueAsBytes(request)));
        if (StringUtils.hasText(route.provider().apiKey())) {
            builder.header("Authorization", "Bearer " + route.provider().apiKey());
        }
        return builder;
    }

    /** 发给上游的请求体。单独拿出来方便测试。 */
    ObjectNode upstreamBody(ObjectNode openAiRequest, ResolvedRoute route, boolean stream) {
        ObjectNode request = openAiRequest.deepCopy();
        request.put("model", route.upstreamModel());
        if (stream) {
            // OpenAI 的流式响应默认不带 usage，必须显式要求，否则网关没法按 token 计费；
            // 和客户端自己传的 stream_options 合并，不覆盖
            JsonNode existing = request.get("stream_options");
            ObjectNode options = existing instanceof ObjectNode o ? o : request.putObject("stream_options");
            options.put("include_usage", true);
        }
        route.requestDefaults().forEach((field, value) -> {
            if (!request.has(field)) {
                request.put(field, value);
            }
        });
        String limitField = route.provider().maxTokensField();
        if (StringUtils.hasText(limitField)) {
            // 同一个意思两个名字：客户端传哪个都行，改写成这个上游认的那个（OpenAI 新模型收到 max_tokens 会直接 400）
            JsonNode limit = request.has("max_completion_tokens") ? request.get("max_completion_tokens") : request.get("max_tokens");
            request.remove("max_tokens");
            request.remove("max_completion_tokens");
            if (limit != null && !limit.isNull()) {
                request.set(limitField, limit);
            }
        }
        return request;
    }

    @Override
    public byte[] toOpenAiResponse(byte[] upstreamBody, ResolvedRoute route) {
        return upstreamBody;
    }

    @Override
    public byte[] toOpenAiError(int status, byte[] upstreamBody) {
        return upstreamBody;
    }

    @Override
    public StreamTranslator newStreamTranslator(ResolvedRoute route) {
        return new StreamTranslator() {
            private boolean done;

            @Override
            public List<String> translate(SseEvent event) {
                if ("[DONE]".equals(event.data())) {
                    done = true;
                }
                return List.of(event.data());
            }

            @Override
            public boolean isComplete() {
                return done;
            }
        };
    }
}
