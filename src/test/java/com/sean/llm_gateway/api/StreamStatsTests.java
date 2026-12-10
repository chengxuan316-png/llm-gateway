package com.sean.llm_gateway.api;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/** 流式统计：哪些 chunk 算"模型开始输出"，用于 TTFT 和断开时的用量估算。 */
class StreamStatsTests {

    @Test
    void toolCallChunksCountAsOutput() {
        ChatCompletionController.RequestStats stats = new ChatCompletionController.RequestStats();

        stats.observeStreamData("{\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"\"}}]}", null);
        assertThat(stats.ttftMillis()).isEqualTo(-1); // 空内容的开场 chunk 不算

        stats.observeStreamData("{\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_1\","
                + "\"type\":\"function\",\"function\":{\"name\":\"plan_itinerary\",\"arguments\":\"\"}}]}}]}", null);
        stats.observeStreamData("{\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,"
                + "\"function\":{\"arguments\":\"{\\\"days\\\":3}\"}}]}}]}", null);

        assertThat(stats.ttftMillis()).isGreaterThanOrEqualTo(0); // 只有工具调用的回复也有 TTFT
        assertThat(stats.contentChunks).isEqualTo(2);
    }

    @Test
    void textChunksStillCount() {
        ChatCompletionController.RequestStats stats = new ChatCompletionController.RequestStats();

        stats.observeStreamData("{\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"}}]}", null);

        assertThat(stats.contentChunks).isEqualTo(1);
    }
}
