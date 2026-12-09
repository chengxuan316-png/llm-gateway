package com.sean.llm_gateway.provider;

import java.util.List;

import com.sean.llm_gateway.sse.SseEvent;

/**
 * 把上游的一个 SSE 事件翻译成 0 个或多个 OpenAI 格式的 data 内容。
 *
 * 一对多的原因：Anthropic 的 ping、content_block_start 这类事件在 OpenAI 里没有对应，翻译成 0 个；
 * 而 message_stop 要翻译成"结束 chunk + usage chunk + [DONE]"三个。
 */
public interface StreamTranslator {

    List<String> translate(SseEvent event);

    /** 是否收到了上游的正常结束标志。流断了但没结束，说明上游中途出了问题。 */
    boolean isComplete();
}
