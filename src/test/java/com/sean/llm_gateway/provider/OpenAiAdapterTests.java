package com.sean.llm_gateway.provider;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;

import org.junit.jupiter.api.Test;

import com.sean.llm_gateway.config.GatewayProperties;

import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/** 输出上限的字段名：客户端用哪个都行，发给上游时改成它认的那个。 */
class OpenAiAdapterTests {

    private final JsonMapper json = JsonMapper.builder().build();
    private final OpenAiAdapter adapter = new OpenAiAdapter(json);

    @Test
    void maxTokensBecomesMaxCompletionTokensForOpenAi() {
        ObjectNode body = adapter.upstreamBody(request("{\"model\":\"gpt\",\"max_tokens\":300}"),
                route("max_completion_tokens"), false);
        assertThat(body.has("max_tokens")).isFalse();
        assertThat(body.get("max_completion_tokens").asInt()).isEqualTo(300);
        assertThat(body.get("model").asString()).isEqualTo("upstream-model");
    }

    @Test
    void maxCompletionTokensBecomesMaxTokensForCompatibleProviders() {
        ObjectNode body = adapter.upstreamBody(request("{\"model\":\"x\",\"max_completion_tokens\":200}"),
                route("max_tokens"), false);
        assertThat(body.has("max_completion_tokens")).isFalse();
        assertThat(body.get("max_tokens").asInt()).isEqualTo(200);
    }

    @Test
    void noLimitStaysNoLimit() {
        ObjectNode body = adapter.upstreamBody(request("{\"model\":\"x\"}"), route("max_completion_tokens"), false);
        assertThat(body.has("max_tokens")).isFalse();
        assertThat(body.has("max_completion_tokens")).isFalse();
    }

    @Test
    void withoutTheSettingTheRequestPassesThrough() {
        ObjectNode body = adapter.upstreamBody(request("{\"model\":\"x\",\"max_tokens\":50}"), route(null), true);
        assertThat(body.get("max_tokens").asInt()).isEqualTo(50);
        assertThat(body.get("stream_options").get("include_usage").asBoolean()).isTrue();
    }

    @Test
    void requestDefaultsFillOnlyWhatTheClientLeftOut() {
        GatewayProperties.Provider provider = new GatewayProperties.Provider(ProviderType.OPENAI, "http://upstream", null, null);
        ResolvedRoute route = new ResolvedRoute("gpt", "upstream-model", "p", provider, adapter, BigDecimal.ZERO,
                BigDecimal.ZERO, java.util.Map.of("reasoning_effort", "none"));

        ObjectNode filled = adapter.upstreamBody(request("{\"model\":\"gpt\",\"tools\":[]}"), route, false);
        assertThat(filled.get("reasoning_effort").asString()).isEqualTo("none");

        ObjectNode kept = adapter.upstreamBody(request("{\"model\":\"gpt\",\"reasoning_effort\":\"high\"}"), route, false);
        assertThat(kept.get("reasoning_effort").asString()).isEqualTo("high");
    }

    private ObjectNode request(String text) {
        return (ObjectNode) json.readTree(text);
    }

    private ResolvedRoute route(String maxTokensField) {
        GatewayProperties.Provider provider =
                new GatewayProperties.Provider(ProviderType.OPENAI, "http://upstream", null, maxTokensField);
        return new ResolvedRoute("alias", "upstream-model", "p", provider, adapter, BigDecimal.ZERO, BigDecimal.ZERO);
    }
}
