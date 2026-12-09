package com.sean.llm_gateway.sse;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;

import org.junit.jupiter.api.Test;

class SseEventReaderTests {

    private static SseEventReader reader(String raw) {
        return new SseEventReader(new ByteArrayInputStream(raw.getBytes(StandardCharsets.UTF_8)));
    }

    @Test
    void readsEventsWithAndWithoutEventType() throws Exception {
        SseEventReader reader = reader("event: message_start\ndata: {\"a\":1}\n\ndata: [DONE]\n\n");

        assertThat(reader.next()).isEqualTo(new SseEvent("message_start", "{\"a\":1}"));
        assertThat(reader.next()).isEqualTo(new SseEvent(null, "[DONE]"));
        assertThat(reader.next()).isNull();
    }

    @Test
    void joinsMultiLineDataAndSkipsComments() throws Exception {
        SseEventReader reader = reader(": keep-alive\n\ndata: line1\ndata: line2\n\n");

        assertThat(reader.next()).isEqualTo(new SseEvent(null, "line1\nline2"));
    }

    @Test
    void handlesNoSpaceAfterColonAndCrLf() throws Exception {
        SseEventReader reader = reader("data:x\r\n\r\n");

        assertThat(reader.next()).isEqualTo(new SseEvent(null, "x"));
    }

    @Test
    void dropsIncompleteTrailingEvent() throws Exception {
        SseEventReader reader = reader("data: complete\n\ndata: half");

        assertThat(reader.next().data()).isEqualTo("complete");
        assertThat(reader.next()).isNull(); // 没有结尾空行的半截事件被丢弃
    }
}
