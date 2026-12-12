package com.sean.llm_gateway.quota;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

import com.sean.llm_gateway.provider.TokenCalibration;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * 没有 usage 时的 token 估算。分词器本身（jtokkit）不在这里测，测的是：数什么、怎么乘系数、
 * 以及"按 chunk 数估"错在哪里。
 */
class TokenEstimatesTests {

    private static final TokenCalibration PLAIN = TokenCalibration.DEFAULT;
    private final JsonMapper json = JsonMapper.builder().build();

    @Test
    void countsWithTheTokenizer() {
        assertThat(TokenEstimates.text("hello world", PLAIN)).isEqualTo(2); // tiktoken o200k_base 的结果
    }

    @Test
    void theCjkFactorOnlyScalesCjkText() {
        TokenCalibration cjkHeavy = new TokenCalibration("o200k_base", 1.0, 2.0);
        int english = TokenEstimates.text("hello world ", PLAIN);
        int chinese = TokenEstimates.text("把浅草寺移到第二天", PLAIN);
        assertThat(TokenEstimates.text("hello world 把浅草寺移到第二天", cjkHeavy)).isEqualTo(english + 2 * chinese);
        assertThat(TokenEstimates.isCjk('，')).isTrue();
        assertThat(TokenEstimates.isCjk('A')).isFalse();
    }

    @Test
    void theSameTextGivesTheSameEstimateHoweverItIsChunked() {
        // 同一段输出，一家每个字一个 chunk，另一家 20 个字一个 chunk：chunk 数差 20 倍，估算值应该一样
        String text = "The itinerary keeps Senso-ji on day one and moves the Tsukiji market visit to the morning.";
        assertThat(estimateFromChunks(text, 1)).isEqualTo(estimateFromChunks(text, 20))
                .isEqualTo(TokenEstimates.text(text, PLAIN));
        assertThat(chunks(text, 1)).isGreaterThan(15 * chunks(text, 20)); // 旧方法：两家的估算差十几倍
    }

    @Test
    void aToolCallWithLongArgumentsInOneChunkIsNotCountedAsOneToken() {
        String arguments = "{\"city\":\"Tokyo\",\"days\":3,\"pace\":\"balanced\",\"must_see\":[\"Senso-ji\",\"teamLab\"]}";
        StringBuilder out = new StringBuilder();
        int chars = TokenEstimates.appendStreamOutput(out, "{\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":"
                + "[{\"index\":0,\"function\":{\"name\":\"plan_itinerary\",\"arguments\":"
                + json.writeValueAsString(arguments) + "}}]}}]}");
        int estimate = TokenEstimates.completionTokens(out, chars, PLAIN);
        assertThat(estimate).isEqualTo(TokenEstimates.text("plan_itinerary" + arguments, PLAIN)).isGreaterThan(20);
    }

    @Test
    void reasoningContentIsCounted() {
        StringBuilder out = new StringBuilder();
        TokenEstimates.appendStreamOutput(out,
                "{\"choices\":[{\"index\":0,\"delta\":{\"reasoning_content\":\"First check opening hours.\"}}]}");
        TokenEstimates.appendStreamOutput(out, "{\"choices\":[{\"index\":0,\"delta\":{\"content\":\"Done.\"}}]}");
        assertThat(out.toString()).isEqualTo("First check opening hours.Done.");
    }

    @Test
    void outputBeyondTheBufferIsExtrapolated() {
        String text = "abc ".repeat(1000);
        StringBuilder buffered = new StringBuilder(text);
        int counted = TokenEstimates.text(text, PLAIN);
        assertThat(TokenEstimates.completionTokens(buffered, text.length() * 3L, PLAIN)).isEqualTo(counted * 3);
    }

    @Test
    void promptCountsMessagesToolCallsAndToolDefinitions() {
        JsonNode request = json.readTree("""
                {"messages":[
                  {"role":"system","content":"You plan trips."},
                  {"role":"user","content":[{"type":"text","text":"3 days in Tokyo"},
                                            {"type":"image_url","image_url":{"url":"https://x/y.png"}}]},
                  {"role":"assistant","content":null,"tool_calls":[{"id":"c1","type":"function",
                     "function":{"name":"plan","arguments":"{\\"days\\":3}"}}]},
                  {"role":"tool","tool_call_id":"c1","content":"ok"}],
                 "tools":[{"type":"function","function":{"name":"plan","parameters":{"type":"object"}}}]}""");
        int withTools = TokenEstimates.promptTokens(request, PLAIN);
        ((tools.jackson.databind.node.ObjectNode) request).remove("tools");
        int withoutTools = TokenEstimates.promptTokens(request, PLAIN);
        assertThat(withTools).isGreaterThan(withoutTools);
        // 4 条消息各 3 个，回复开头 3 个，再加文字本身
        assertThat(withoutTools).isGreaterThan(4 * 3 + 3);
    }

    @Test
    void anUnknownTokenizerFailsAtStartup() {
        assertThatThrownBy(() -> TokenEstimates.requireTokenizer("m", "llama3"))
                .hasMessageContaining("unknown tokenizer 'llama3'");
    }

    @Test
    void theLabelRecordsHowABillWasEstimated() {
        assertThat(TokenCalibration.of(null, 1.1, null).label()).isEqualTo("o200k_base*1.10/1.10");
        assertThat(TokenCalibration.of("cl100k_base", 1.0, 1.35).label()).isEqualTo("cl100k_base*1.00/1.35");
    }

    // ------------------------------------------------------------ helpers

    private int estimateFromChunks(String text, int charsPerChunk) {
        StringBuilder out = new StringBuilder();
        long chars = 0;
        for (int i = 0; i < text.length(); i += charsPerChunk) {
            String piece = text.substring(i, Math.min(text.length(), i + charsPerChunk));
            chars += TokenEstimates.appendStreamOutput(out, "{\"choices\":[{\"index\":0,\"delta\":{\"content\":"
                    + json.writeValueAsString(piece) + "}}]}");
        }
        return TokenEstimates.completionTokens(out, chars, PLAIN);
    }

    private static int chunks(String text, int charsPerChunk) {
        return (text.length() + charsPerChunk - 1) / charsPerChunk;
    }
}
