package com.sean.llm_gateway.provider;

import com.sean.llm_gateway.config.GatewayProperties;

/**
 * 一次请求查完路由之后的结果：客户端要的模型名、实际发给上游的模型名、上游配置、用哪个适配器。
 */
public record ResolvedRoute(
        String alias,
        String upstreamModel,
        String providerName,
        GatewayProperties.Provider provider,
        ProviderAdapter adapter) {
}
