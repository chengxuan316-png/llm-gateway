package com.sean.llm_gateway.sse;

/**
 * 一个 SSE 事件。OpenAI 只用 data；Anthropic 还会用 event 字段标明事件类型（message_start 等）。
 *
 * @param event 事件类型，没有 event: 行时为 null
 * @param data  多行 data 用换行拼接后的内容
 */
public record SseEvent(String event, String data) {
}
