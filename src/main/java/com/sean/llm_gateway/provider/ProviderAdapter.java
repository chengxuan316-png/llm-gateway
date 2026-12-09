package com.sean.llm_gateway.provider;

import java.net.http.HttpRequest;

import tools.jackson.databind.node.ObjectNode;

/**
 * 适配器模式：网关内部统一用 OpenAI 格式，每种上游协议实现一个适配器，负责双向翻译。
 *
 * 新接一种协议（比如 Gemini），只需要新增一个实现类，Controller 一行都不用改（开闭原则）。
 */
public interface ProviderAdapter {

    ProviderType type();

    /**
     * 把 OpenAI 格式的请求翻译成上游格式，返回还没设置超时的请求（超时由 UpstreamClient 统一加）。
     *
     * @throws InvalidRequestException 请求里有这个上游不支持的东西
     */
    HttpRequest.Builder buildRequest(ObjectNode openAiRequest, ResolvedRoute route, boolean stream);

    /** 非流式成功响应：上游格式 → OpenAI 格式。 */
    byte[] toOpenAiResponse(byte[] upstreamBody, ResolvedRoute route);

    /** 上游返回错误状态码时，把错误体翻译成 OpenAI 的错误格式。 */
    byte[] toOpenAiError(int status, byte[] upstreamBody);

    /** 每个流式请求新建一个翻译器：它有状态（比如要记住消息 id、累计用量）。 */
    StreamTranslator newStreamTranslator(ResolvedRoute route);
}
