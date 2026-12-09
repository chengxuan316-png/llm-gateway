package com.sean.llm_gateway.sse;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;

/**
 * 按 SSE 规范从字节流里一个一个地读出事件。
 *
 * 规则（WHATWG 规范的简化版）：
 * - "字段: 值" 一行一个字段，冒号后的一个空格会被去掉
 * - 同一个事件可以有多行 data，用换行拼起来
 * - 以冒号开头的是注释（常用作心跳），忽略
 * - 空行表示一个事件结束
 * - 流结束时还没遇到空行的半截事件按规范丢弃
 */
public class SseEventReader {

    private final BufferedReader reader;

    public SseEventReader(InputStream in) {
        this.reader = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8));
    }

    /** 返回下一个事件；流正常结束返回 null。读取失败（上游断开）抛 IOException。 */
    public SseEvent next() throws IOException {
        String event = null;
        StringBuilder data = null;
        String line;
        while ((line = reader.readLine()) != null) {
            if (line.isEmpty()) {
                if (data != null) {
                    return new SseEvent(event, data.toString());
                }
                event = null; // 只有 event 没有 data 的事件，按规范不派发
                continue;
            }
            if (line.startsWith(":")) {
                continue;
            }
            int colon = line.indexOf(':');
            String field = colon < 0 ? line : line.substring(0, colon);
            String value = colon < 0 ? "" : line.substring(colon + 1);
            if (value.startsWith(" ")) {
                value = value.substring(1);
            }
            switch (field) {
                case "event" -> event = value;
                case "data" -> data = data == null ? new StringBuilder(value) : data.append('\n').append(value);
                default -> { } // id、retry 等字段网关用不到
            }
        }
        return null;
    }
}
