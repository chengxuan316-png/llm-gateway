package com.sean.llm_gateway.provider;

import java.math.BigDecimal;

import com.sean.llm_gateway.config.GatewayProperties;

/**
 * 一次请求查完路由之后的结果：客户端要的模型名、实际发给上游的模型名、上游配置、用哪个适配器、单价。
 *
 * @param inputPrice  美元 / 每百万输入 token，免费为 0
 * @param outputPrice 美元 / 每百万输出 token，免费为 0
 */
public record ResolvedRoute(
        String alias,
        String upstreamModel,
        String providerName,
        GatewayProperties.Provider provider,
        ProviderAdapter adapter,
        BigDecimal inputPrice,
        BigDecimal outputPrice) {
}
