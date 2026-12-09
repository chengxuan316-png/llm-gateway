package com.sean.llm_gateway.quota;

import java.util.List;

import tools.jackson.databind.JsonNode;

/**
 * 请求发出去之前，网关还不知道会用掉多少 token，只能估：
 * - 输入：按"平均 4 个字节约 1 个 token"粗估。不引入分词器，因为每家模型的分词器都不一样，
 *   而且这个数只用于预扣和预占，请求结束后会用上游返回的真实 usage 纠正。
 * - 输出：用请求里的 max_tokens；没写就用配置的默认值。
 */
public final class TokenEstimates {

    private TokenEstimates() {
    }

    public static int prompt(int requestBytes) {
        return Math.max(1, requestBytes / 4);
    }

    public static int completion(JsonNode request, int defaultCompletionTokens) {
        for (String field : List.of("max_completion_tokens", "max_tokens")) {
            JsonNode value = request.get(field);
            if (value != null && value.isIntegralNumber() && value.asInt() > 0) {
                return value.asInt();
            }
        }
        return defaultCompletionTokens;
    }
}
