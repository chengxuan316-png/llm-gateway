package com.sean.llm_gateway.quota;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.sql.SQLTransientConnectionException;
import java.util.List;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.api.Test;
import org.springframework.dao.CannotAcquireLockException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.jdbc.CannotGetJdbcConnectionException;
import org.springframework.transaction.CannotCreateTransactionException;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

/**
 * 消费者怎么判断一条消息"重试也没用"：结构校验，以及异常分类（数据库暂时不可用才重试，其他送死信）。
 * 之前 {}、null、{"records":null} 都能通过 JSON 解析，到写库时空指针，被当成数据库错误无限重试，卡住整个分区。
 */
class KafkaUsageConsumerTests {

    private final KafkaUsageConsumer consumer = new KafkaUsageConsumer(null, null, JsonMapper.builder().build(),
            new SimpleMeterRegistry(), "localhost:1", "t", "g");

    private static final String GOOD = """
            {"requestId":"r-1","keyId":7,"metered":true,"model":"m","provider":"p","status":200,"outcome":"OK",
             "promptTokens":1,"completionTokens":2,"costMicros":3,"latencyMs":4,"createdAt":"2026-12-13T10:00:00",
             "stream":false,"usageEstimated":false,"redisPending":false,"attempts":1,"awaitSettle":false}""";

    @ParameterizedTest
    @ValueSource(strings = {
            "{}",
            "null",
            "{\"records\":null}",
            "{\"records\":[null]}",
            "{\"records\":[{}]}",
            "{\"records\":[{\"requestId\":\"r\",\"keyId\":7,\"model\":\"m\",\"provider\":\"p\",\"outcome\":\"OK\"}]}",
            "{\"records\":[],\"settledEarlier\":{\"r\":null}}"})
    void structurallyBrokenBatchesAreRejectedBeforeTheDatabase(String message) {
        // 校验拦下（InvalidBatchException），或者 JSON 解析时就拦下（缺了基本类型字段）：都不会重试
        Throwable thrown = org.assertj.core.api.Assertions.catchThrowable(() -> consumer.validate(message.getBytes()));
        assertThat(thrown).isInstanceOfAny(KafkaUsageConsumer.InvalidBatchException.class, JacksonException.class);
        assertThat(KafkaUsageConsumer.recoverable(thrown)).isFalse();
    }

    @Test
    void emptyAndUnparseableMessagesAreRejectedToo() {
        assertThatThrownBy(() -> consumer.validate(new byte[0]))
                .isInstanceOf(KafkaUsageConsumer.InvalidBatchException.class);
        assertThatThrownBy(() -> consumer.validate(null))
                .isInstanceOf(KafkaUsageConsumer.InvalidBatchException.class);
        assertThatThrownBy(() -> consumer.validate("{not json".getBytes())).isInstanceOf(JacksonException.class);
    }

    @Test
    void fieldsLongerThanTheirColumnsAreRejected() {
        String tooLong = GOOD.replace("\"model\":\"m\"", "\"model\":\"" + "x".repeat(65) + "\"");
        assertThatThrownBy(() -> consumer.validate(("{\"records\":[" + tooLong + "]}").getBytes()))
                .isInstanceOf(KafkaUsageConsumer.InvalidBatchException.class).hasMessageContaining("model");
        String negative = GOOD.replace("\"costMicros\":3", "\"costMicros\":-3");
        assertThatThrownBy(() -> consumer.validate(("{\"records\":[" + negative + "]}").getBytes()))
                .isInstanceOf(KafkaUsageConsumer.InvalidBatchException.class);
    }

    @Test
    void recordsWithoutAKeyATimeOrAnIdAreRejected() {
        for (String broken : List.of(GOOD.replace("\"keyId\":7", "\"keyId\":0"),
                GOOD.replace(",\"createdAt\":\"2026-12-13T10:00:00\"", ""),
                GOOD.replace("\"requestId\":\"r-1\"", "\"requestId\":\"  \""),
                GOOD.replace("\"latencyMs\":4", "\"latencyMs\":-1"))) {
            assertThatThrownBy(() -> consumer.validate(("{\"records\":[" + broken + "]}").getBytes()))
                    .as(broken).isInstanceOf(KafkaUsageConsumer.InvalidBatchException.class);
        }
    }

    @Test
    void aWellFormedBatchPasses() {
        assertThat(consumer.validate(("{\"records\":[" + GOOD + "],\"settledEarlier\":{\"r-0\":3}}").getBytes())
                .records()).hasSize(1);
        assertThat(consumer.validate("{\"records\":[]}".getBytes()).records()).isEmpty();
    }

    @Test
    void onlyATemporarilyUnavailableDatabaseIsWorthRetrying() {
        assertThat(KafkaUsageConsumer.recoverable(new CannotGetJdbcConnectionException("down"))).isTrue();
        assertThat(KafkaUsageConsumer.recoverable(new QueryTimeoutException("slow"))).isTrue();
        assertThat(KafkaUsageConsumer.recoverable(new CannotAcquireLockException("deadlock"))).isTrue();
        assertThat(KafkaUsageConsumer.recoverable(new CannotCreateTransactionException("pool"))).isTrue();
        assertThat(KafkaUsageConsumer.recoverable(new SQLTransientConnectionException())).isTrue();
        // 再均衡时两个消费者并发写同一批：重试一次，去重就会跳过
        assertThat(KafkaUsageConsumer.recoverable(new DuplicateKeyException("dup"))).isTrue();
        // 数据的问题：重试结果一样
        assertThat(KafkaUsageConsumer.recoverable(new DataIntegrityViolationException("column too long"))).isFalse();
        assertThat(KafkaUsageConsumer.recoverable(new NullPointerException())).isFalse();
        assertThat(KafkaUsageConsumer.recoverable(new KafkaUsageConsumer.InvalidBatchException("x"))).isFalse();
    }
}
