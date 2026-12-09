package com.sean.llm_gateway.provider;

/** 上游使用哪种 API 协议。很多国产模型（DeepSeek、通义等）都兼容 OpenAI 协议，归为 OPENAI。 */
public enum ProviderType {
    OPENAI,
    ANTHROPIC
}
