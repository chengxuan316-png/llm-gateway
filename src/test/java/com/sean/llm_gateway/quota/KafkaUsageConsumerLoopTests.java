package com.sean.llm_gateway.quota;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.CannotGetJdbcConnectionException;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import tools.jackson.databind.json.JsonMapper;

/**
 * 消费循环本身（MockConsumer / MockProducer 代替 Kafka，模拟的仓库代替 MySQL）：
 * 数据库故障时退回位移、恢复后重新消费；死信发不出去时不跳过；批次内部重复的 request_id；
 * 一直撞唯一索引的消息最终送死信；每种情况之后，后面的正常消息照常消费。
 */
class KafkaUsageConsumerLoopTests {

    private static final TopicPartition PARTITION = new TopicPartition("usage", 0);
    private static final JsonMapper JSON = JsonMapper.builder().build();

    private final ReplayingConsumer kafka = new ReplayingConsumer();
    private final FlakyProducer dlq = new FlakyProducer();
    private final UsageLogRepository repository = mock(UsageLogRepository.class);
    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    private final QuotaService quota = mock(QuotaService.class);
    /** 测试可以让"建 Kafka 客户端"失败：模拟客户端出意外 */
    private final java.util.concurrent.atomic.AtomicReference<java.util.function.Supplier<RuntimeException>> clientFailure =
            new java.util.concurrent.atomic.AtomicReference<>();
    private final java.util.concurrent.atomic.AtomicReference<Error> clientError = new java.util.concurrent.atomic.AtomicReference<>();
    private final KafkaUsageConsumer consumer = new KafkaUsageConsumer(repository, quota, JSON,
            meters, "mock:9092", "usage", "g", new KafkaUsageConsumer.Clients() {
                @Override
                public Consumer<String, byte[]> consumer(Properties props) {
                    Error error = clientError.getAndSet(null);
                    if (error != null) {
                        throw error;
                    }
                    var failure = clientFailure.getAndSet(null);
                    if (failure != null) {
                        throw failure.get();
                    }
                    return kafka;
                }

                @Override
                public Producer<String, byte[]> producer(Properties props) {
                    return dlq;
                }
            });

    /**
     * MockConsumer 把 poll 过的记录直接丢掉，seek 回去也读不到了；真的 Kafka 会从那个位移重新给。
     * 这里记住每条记录，seek 时把那个位移之后的重新放回去，行为才和真的一样。
     */
    static final class ReplayingConsumer extends MockConsumer<String, byte[]> {
        private final List<ConsumerRecord<String, byte[]>> log = new ArrayList<>();

        ReplayingConsumer() {
            super("earliest");
        }

        @Override
        public synchronized void addRecord(ConsumerRecord<String, byte[]> record) {
            log.add(record);
            super.addRecord(record);
        }

        @Override
        public synchronized void seek(TopicPartition partition, long offset) {
            super.seek(partition, offset);
            log.stream().filter(r -> r.partition() == partition.partition() && r.offset() >= offset)
                    .forEach(super::addRecord);
        }
    }

    /** 死信 producer：前 failuresLeft 次发送失败，之后正常 */
    static final class FlakyProducer extends MockProducer<String, byte[]> {
        final AtomicInteger failuresLeft = new AtomicInteger();

        FlakyProducer() {
            super(true, null, new StringSerializer(), new ByteArraySerializer());
        }

        @Override
        public synchronized Future<RecordMetadata> send(ProducerRecord<String, byte[]> record) {
            if (failuresLeft.getAndDecrement() > 0) {
                return CompletableFuture.failedFuture(new org.apache.kafka.common.errors.TimeoutException("dlq down"));
            }
            return super.send(record);
        }
    }

    @AfterEach
    void stop() {
        consumer.stop();
    }

    @Test
    void aDatabaseOutageRewindsTheOffsetAndTheBatchIsWrittenOnceTheDatabaseIsBack() throws Exception {
        when(repository.saveBatch(anyList(), anyMap()))
                .thenThrow(new CannotGetJdbcConnectionException("database down"))
                .thenThrow(new CannotGetJdbcConnectionException("still down"))
                .thenReturn(new UsageLogRepository.Saved(1, Map.of()));
        start(batch(record("a", 1, 10)));
        await(() -> committed() == 1);
        verify(repository, times(3)).saveBatch(anyList(), anyMap());
        assertThat(meters.counter("gateway.usage.kafka.consume.failures").count()).isEqualTo(2);
        assertThat(dlq.history()).as("a database outage is not a data problem").isEmpty();
    }

    @Test
    void ifTheDeadLetterTopicIsDownTheMessageIsNotSkipped() throws Exception {
        dlq.failuresLeft.set(2);
        when(repository.saveBatch(anyList(), anyMap())).thenReturn(new UsageLogRepository.Saved(1, Map.of()));
        start("{}".getBytes(), batch(record("b", 1, 10)));
        await(() -> committed() == 2);
        assertThat(dlq.history()).hasSize(1);
        assertThat(new String(dlq.history().get(0).value())).isEqualTo("{}");
        assertThat(meters.counter("gateway.usage.kafka.consume.failures").count())
                .as("two failed attempts to park it, then it went through").isEqualTo(2);
        verify(repository, times(1)).saveBatch(anyList(), anyMap()); // 只有后面那条正常消息写了库
    }

    @Test
    void theSameBillTwiceInOneBatchIsWrittenOnce() throws Exception {
        List<List<UsageRecord>> written = captureWrites();
        start(batch(record("c", 1, 10), record("c", 1, 10), record("d", 1, 20)));
        await(() -> committed() == 1);
        assertThat(written).hasSize(1);
        assertThat(written.get(0)).extracting(UsageRecord::requestId).containsExactly("c", "d");
        assertThat(dlq.history()).isEmpty();
    }

    @Test
    void conflictingCopiesOfOneRequestGoToTheDeadLetterTopicAndTheRestIsWritten() throws Exception {
        List<List<UsageRecord>> written = captureWrites();
        start(batch(record("e", 1, 10), record("e", 1, 99), record("f", 1, 20)),
                batch(record("g", 2, 10), record("g", 3, 10)),
                batch(record("h", 1, 30)));
        await(() -> committed() == 3);
        // 金额不同、key 不同的两组各进一条死信，带上全部冲突的版本
        assertThat(dlq.history()).hasSize(2);
        KafkaUsageSink.Batch parked = JSON.readValue(dlq.history().get(0).value(), KafkaUsageSink.Batch.class);
        assertThat(parked.records()).extracting(UsageRecord::costMicros).containsExactly(10L, 99L);
        assertThat(new String(dlq.history().get(0).headers().lastHeader("x-error").value()))
                .contains("ConflictingDuplicateException").contains("[e]");
        assertThat(meters.counter("gateway.usage.conflicting.duplicates").count()).isEqualTo(4);
        // 同一批里没冲突的照常写；后面的消息照常消费
        assertThat(written).extracting(w -> w.stream().map(UsageRecord::requestId).toList())
                .containsExactly(List.of("f"), List.of(), List.of("h"));
    }

    @Test
    void aMessageThatKeepsHittingTheUniqueIndexIsEventuallyParked() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        when(repository.saveBatch(anyList(), anyMap())).thenAnswer(invocation -> {
            calls.incrementAndGet();
            List<UsageRecord> records = invocation.getArgument(0);
            if (records.get(0).requestId().equals("stuck")) {
                throw new DuplicateKeyException("Duplicate entry 'stuck'");
            }
            return new UsageLogRepository.Saved(records.size(), Map.of());
        });
        start(batch(record("stuck", 1, 10)), batch(record("next", 1, 10)));
        await(() -> committed() == 2);
        assertThat(calls.get()).as("the first try plus %d retries, then the next message",
                KafkaUsageConsumer.MAX_DUPLICATE_KEY_RETRIES).isEqualTo(KafkaUsageConsumer.MAX_DUPLICATE_KEY_RETRIES + 2);
        assertThat(dlq.history()).hasSize(1);
        assertThat(new String(dlq.history().get(0).headers().lastHeader("x-error").value()))
                .contains("DuplicateKeyException");
    }

    @Test
    void aBriefDuplicateKeyRaceIsRetriedNotParked() throws Exception {
        when(repository.saveBatch(anyList(), anyMap()))
                .thenThrow(new DuplicateKeyException("another consumer wrote it first"))
                .thenReturn(new UsageLogRepository.Saved(0, Map.of()));
        start(batch(record("race", 1, 10)));
        await(() -> committed() == 1);
        assertThat(dlq.history()).isEmpty();
        verify(repository, times(2)).saveBatch(anyList(), anyMap());
    }

    @Test
    void anUnexpectedErrorIsNotMistakenForADatabaseOutage() throws Exception {
        when(repository.saveBatch(anyList(), anyMap())).thenThrow(new IllegalStateException("bug"));
        start(batch(record("i", 1, 10)));
        await(() -> committed() == 1);
        assertThat(dlq.history()).hasSize(1);
        verify(repository, times(1)).saveBatch(anyList(), anyMap());
    }

    @Test
    void failingToCleanUpRedisMarkersDoesNotReplayAWrittenBatch() throws Exception {
        // 账单已经入库，删 Redis 标记失败（Redis 不可用）：不能因此重试，否则同一批又处理一遍
        when(repository.saveBatch(anyList(), anyMap()))
                .thenReturn(new UsageLogRepository.Saved(1, Map.of(1L, List.of("j"))));
        org.mockito.Mockito.doThrow(new IllegalStateException("redis down")).when(quota).forgetSettlements(anyMap());
        start(batch(record("j", 1, 10)), batch(record("k", 1, 10)));
        await(() -> committed() == 2);
        verify(repository, times(2)).saveBatch(anyList(), anyMap());
        assertThat(dlq.history()).isEmpty();
    }

    @Test
    void retryCountsAreKeptPerPartition() throws Exception {
        // 两个分区各有一条一直撞唯一索引的消息，轮流失败。共用一个计数器时会互相清零，谁都到不了上限
        when(repository.saveBatch(anyList(), anyMap())).thenThrow(new DuplicateKeyException("Duplicate entry"));
        TopicPartition other = new TopicPartition("usage", 1);
        consumer.backoffMillis(5);
        kafka.schedulePollTask(() -> {
            kafka.rebalance(List.of(PARTITION, other));
            kafka.updateBeginningOffsets(Map.of(PARTITION, 0L, other, 0L));
            kafka.addRecord(new ConsumerRecord<>("usage", 0, 0, "a", batch(record("p0", 1, 10))));
            kafka.addRecord(new ConsumerRecord<>("usage", 1, 0, "b", batch(record("p1", 1, 10))));
        });
        consumer.start();
        await(() -> committed() == 1 && committed(other) == 1);
        assertThat(dlq.history()).hasSize(2);
        verify(repository, times(2 * (KafkaUsageConsumer.MAX_DUPLICATE_KEY_RETRIES + 1))).saveBatch(anyList(), anyMap());
    }

    @Test
    void anUnexpectedClientFailureRebuildsTheClientsAndCarriesOn() throws Exception {
        when(repository.saveBatch(anyList(), anyMap())).thenReturn(new UsageLogRepository.Saved(1, Map.of()));
        clientFailure.set(() -> new org.apache.kafka.common.KafkaException("broker metadata unavailable"));
        start(batch(record("l", 1, 10)));
        await(() -> committed() == 1);
        assertThat(meters.counter("gateway.usage.kafka.consumer.restarts").count()).isEqualTo(1);
        assertThat(consumer.isRunning()).isTrue();
    }

    @Test
    void ifTheThreadDiesItSaysSoAndCanBeStartedAgain() throws Exception {
        clientError.set(new OutOfMemoryError("simulated"));
        consumer.start();
        await(() -> !consumer.isRunning());
        assertThat(meters.get("gateway.usage.kafka.consumer.running").gauge().value()).isZero();

        when(repository.saveBatch(anyList(), anyMap())).thenReturn(new UsageLogRepository.Saved(1, Map.of()));
        start(batch(record("m", 1, 10)));
        await(() -> committed() == 1);
        assertThat(consumer.isRunning()).isTrue();
    }

    // ------------------------------------------------------------------

    private List<List<UsageRecord>> captureWrites() {
        List<List<UsageRecord>> written = Collections.synchronizedList(new ArrayList<>());
        when(repository.saveBatch(anyList(), anyMap())).thenAnswer(invocation -> {
            List<UsageRecord> records = invocation.getArgument(0);
            written.add(List.copyOf(records));
            return new UsageLogRepository.Saved(records.size(), Map.of());
        });
        return written;
    }

    private void start(byte[]... messages) {
        consumer.backoffMillis(5);
        kafka.schedulePollTask(() -> {
            kafka.rebalance(List.of(PARTITION));
            kafka.updateBeginningOffsets(Map.of(PARTITION, 0L));
            for (int i = 0; i < messages.length; i++) {
                kafka.addRecord(new ConsumerRecord<>("usage", 0, i, "instance", messages[i]));
            }
        });
        consumer.start();
    }

    private long committed() {
        return committed(PARTITION);
    }

    private long committed(TopicPartition partition) {
        var offsets = kafka.committed(Set.of(partition));
        return offsets.get(partition) == null ? 0 : offsets.get(partition).offset();
    }

    private static byte[] batch(UsageRecord... records) {
        return JSON.writeValueAsBytes(new KafkaUsageSink.Batch("instance", List.of(records), Map.of()));
    }

    private static UsageRecord record(String requestId, long keyId, long cost) {
        return new UsageRecord(requestId, keyId, true, "m", "p", false, 200, "OK", 10, 5, false, cost, null, 100,
                LocalDateTime.of(2026, 12, 13, 12, 0), false, 1, null, null, null, null, null, null, 1L, false);
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 10_000;
        while (!condition.getAsBoolean()) {
            assertThat(System.currentTimeMillis()).as("condition not met in time").isLessThan(deadline);
            Thread.sleep(10);
        }
    }
}
