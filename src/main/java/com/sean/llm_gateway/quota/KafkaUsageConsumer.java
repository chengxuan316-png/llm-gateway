package com.sean.llm_gateway.quota;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.kafka.KafkaClientMetrics;
import tools.jackson.databind.json.JsonMapper;

/**
 * 从 Kafka 读账单批次写进 MySQL（gateway.usage.sink=kafka 且 gateway.usage.kafka.consume=true）。
 *
 * 每个网关实例都可以跑一个，同一个消费组：Kafka 把分区分给它们，一个分区同时只有一个消费者，批次按顺序处理。
 * 也可以把 consume 关掉，单独部署写库的服务。
 *
 * 至少一次 + 幂等：
 *   - 关掉自动提交，一条消息写库事务提交之后才提交它的位移；写完、提交位移之前崩了，重启后再写一次，
 *     saveBatch 按 request_id 去重（唯一索引兜底），结算结果按版本标记，重复执行结果一样；
 *   - 写库失败（MySQL 不可用）：退回这个分区的位移（seek），等一会儿再读同一条，继续 poll 保持在组里，
 *     不会因为卡在一条消息上超过 max.poll.interval 被踢出消费组。账单在 Kafka 里等着，不丢。
 * 写库成功后删掉 Redis 里用不到的"已结算"标记（和直接写库时一样）。
 *
 * 失败分两类，处理方式相反：
 *   - 可恢复（数据库连不上、超时、死锁、事务提交失败）：这条消息没问题，过一会儿再写就能成功。退回位移、退避重试，不跳过；
 *   - 不可恢复（JSON 坏了、结构不对、字段缺失或越界、违反表约束，以及其他任何非数据库异常）：重试多少次结果都一样，
 *     一直重试会卡住整个分区，后面的正常账单全部进不了库。原样转发到死信 topic（<topic>.dlq，带上错误原因和原来的位置），
 *     计数告警，跳过它继续。不能直接丢：里面是钱，要人工处理。死信也发不出去，就不跳过，继续重试。
 * 结构在写库之前先校验（{@link #validate}），不让 null 一路走到 SQL 里变成空指针。
 * 分类见 {@link #recoverable}：只有明确是"数据库暂时不可用"的异常才重试，拿不准的一律当数据问题送死信，
 * 宁可让人多看一条死信，也不能让一个分区永远卡住。唯一索引冲突虽然算可恢复（并发写同一批），
 * 同一条消息连续撞 {@value #MAX_DUPLICATE_KEY_RETRIES} 次以上也送死信。
 * 批次内部的重复 request_id 见 {@link #apply}。
 */
@Component
@ConditionalOnExpression("'${gateway.usage.sink:jdbc}' == 'kafka' and ${gateway.usage.kafka.consume:true}")
public class KafkaUsageConsumer implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(KafkaUsageConsumer.class);
    private static final long MAX_BACKOFF_MILLIS = 10_000;

    /** 同一条消息撞唯一索引最多重试几次：再均衡时的并发写一两次就过去了，一直撞说明是数据问题 */
    static final int MAX_DUPLICATE_KEY_RETRIES = 3;

    /** 建 Kafka 客户端：生产环境连真的 Kafka，测试换成 MockConsumer / MockProducer */
    interface Clients {
        Consumer<String, byte[]> consumer(Properties props);

        Producer<String, byte[]> producer(Properties props);
    }

    private static final Clients KAFKA = new Clients() {
        @Override
        public Consumer<String, byte[]> consumer(Properties props) {
            return new KafkaConsumer<>(props, new StringDeserializer(), new ByteArrayDeserializer());
        }

        @Override
        public Producer<String, byte[]> producer(Properties props) {
            return new KafkaProducer<>(props, new StringSerializer(), new ByteArraySerializer());
        }
    };

    private final UsageLogRepository repository;
    private final QuotaService quota;
    private final JsonMapper json;
    private final MeterRegistry meters;
    private final Clients clients;
    private final Properties props = new Properties();
    private final String topic;
    private final Counter batches;
    private final Counter inserted;
    private final Counter failures;
    private final Counter deadLetters;
    private final Counter conflicts;
    private final Counter restarts;
    private final String deadLetterTopic;
    private volatile long backoffMillis = 200;
    private volatile boolean running;
    private volatile Consumer<String, byte[]> consumer;
    private Thread worker;

    @Autowired
    public KafkaUsageConsumer(UsageLogRepository repository, QuotaService quota, JsonMapper json, MeterRegistry meters,
                              @Value("${gateway.usage.kafka.bootstrap-servers}") String bootstrapServers,
                              @Value("${gateway.usage.kafka.topic}") String topic,
                              @Value("${gateway.usage.kafka.group}") String group) {
        this(repository, quota, json, meters, bootstrapServers, topic, group, KAFKA);
    }

    KafkaUsageConsumer(UsageLogRepository repository, QuotaService quota, JsonMapper json, MeterRegistry meters,
                       String bootstrapServers, String topic, String group, Clients clients) {
        this.repository = repository;
        this.quota = quota;
        this.json = json;
        this.meters = meters;
        this.clients = clients;
        this.topic = topic;
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, group);
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"); // 新的消费组从头读：不漏掉建组之前发的账单
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 20);
        this.batches = Counter.builder("gateway.usage.kafka.consumed").tag("unit", "batches").register(meters);
        this.inserted = Counter.builder("gateway.usage.kafka.consumed").tag("unit", "inserted").register(meters);
        this.failures = Counter.builder("gateway.usage.kafka.consume.failures").register(meters);
        this.deadLetters = Counter.builder("gateway.usage.kafka.dead.letters")
                .description("usage batches that could not be read and were parked in the dead-letter topic")
                .register(meters);
        this.conflicts = Counter.builder("gateway.usage.conflicting.duplicates")
                .description("usage records sharing a request ID with different charges, set aside for a person")
                .register(meters);
        this.restarts = Counter.builder("gateway.usage.kafka.consumer.restarts")
                .description("times the consumer hit an unexpected error and rebuilt its Kafka clients").register(meters);
        io.micrometer.core.instrument.Gauge.builder("gateway.usage.kafka.consumer.running", this, k -> k.running ? 1 : 0)
                .register(meters);
        this.deadLetterTopic = topic + ".dlq";
    }

    /** 测试用：退避的起点（默认 200ms，测试里调小） */
    void backoffMillis(long millis) {
        this.backoffMillis = millis;
    }

    /**
     * 消费线程的主循环：客户端出了意外（不是 stop() 叫醒的）就关掉、退避后重建，只要还在运行就一直消费。
     * 万一连这里都没兜住（Error），线程退出前把 running 改回 false：isRunning() 如实反映状态，start() 能再拉起来。
     */
    private void run() {
        long restartBackoff = backoffMillis;
        try {
            while (running) {
                try {
                    session();
                    restartBackoff = backoffMillis;
                } catch (WakeupException e) {
                    // stop() 叫醒的：下一轮 while 判断 running 退出
                } catch (RuntimeException e) {
                    restarts.increment();
                    log.error("Kafka usage consumer failed, restarting in {}ms", restartBackoff, e);
                    sleep(restartBackoff);
                    restartBackoff = Math.min(restartBackoff * 2, MAX_BACKOFF_MILLIS);
                }
            }
        } finally {
            synchronized (this) {
                if (worker == Thread.currentThread()) { // stop() 之后马上 start() 的新线程不受影响
                    running = false;
                    consumer = null;
                    worker = null;
                }
            }
        }
    }

    private void session() {
        Properties producerProps = new Properties();
        producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, props.get(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG));
        producerProps.put(ProducerConfig.ACKS_CONFIG, "all");
        try (Consumer<String, byte[]> c = clients.consumer(props);
             KafkaClientMetrics metrics = new KafkaClientMetrics(c);
             Producer<String, byte[]> dlq = clients.producer(producerProps)) {
            metrics.bindTo(meters);
            consumer = c;
            c.subscribe(List.of(topic));
            consume(c, dlq);
        } finally {
            consumer = null;
        }
    }

    /** 一个分区上正在重试的那条消息：位移，和它连续撞唯一索引的次数。每个分区各记各的 */
    private record Retry(long offset, int duplicateKeyFailures) {
    }

    private void consume(Consumer<String, byte[]> c, Producer<String, byte[]> dlq) {
        long backoff = backoffMillis;
        // 按分区记：两个分区交替失败时共用一个计数器，会互相清零，谁都到不了上限（review 实测各试了 6 次、死信 0 条）
        Map<TopicPartition, Retry> retries = new java.util.HashMap<>();
        while (running) {
            ConsumerRecords<String, byte[]> polled = c.poll(Duration.ofMillis(500));
            for (TopicPartition partition : polled.partitions()) {
                for (ConsumerRecord<String, byte[]> message : polled.records(partition)) {
                    try {
                        try {
                            apply(message, partition, dlq);
                        } catch (RuntimeException e) {
                            Retry previous = retries.get(partition);
                            int duplicates = previous != null && previous.offset() == message.offset()
                                    ? previous.duplicateKeyFailures() : 0;
                            if (e instanceof org.springframework.dao.DuplicateKeyException) {
                                duplicates++;
                            }
                            boolean stuckOnDuplicates = duplicates > MAX_DUPLICATE_KEY_RETRIES;
                            if (recoverable(e) && !stuckOnDuplicates) {
                                retries.put(partition, new Retry(message.offset(), duplicates));
                                throw e; // 数据库的问题：下面退回位移重试
                            }
                            deadLetter(dlq, partition, message, message.value(), e);
                        }
                        c.commitSync(Map.of(partition, new OffsetAndMetadata(message.offset() + 1)));
                        backoff = backoffMillis;
                        retries.remove(partition);
                    } catch (WakeupException e) {
                        throw e;
                    } catch (RuntimeException e) {
                        failures.increment();
                        log.warn("could not write usage batch {}@{} to the database, retrying in {}ms: {}",
                                partition, message.offset(), backoff, e.getMessage());
                        try {
                            c.seek(partition, message.offset()); // 下次 poll 从这条重新读
                        } catch (IllegalStateException revoked) {
                            // 分区刚被分给了别的实例（再均衡）：它会从最后提交的位移接着处理
                        }
                        sleep(backoff);
                        backoff = Math.min(backoff * 2, MAX_BACKOFF_MILLIS);
                        break; // 这个分区后面的先不处理，保持顺序
                    }
                }
            }
        }
    }

    /** 消息结构不对：重试也没用 */
    static final class InvalidBatchException extends RuntimeException {
        InvalidBatchException(String message) {
            super(message);
        }
    }

    /**
     * 写一批：和写库线程直接写库是同一个方法，按 request_id 去重。
     * 批次内部同一个 request_id 出现多次：计费内容相同的只写一条；计费内容不同的（金额、key、token 数、模型不一样）
     * 不知道哪条对，单独打包送死信、计数告警，这一批其余的照常写。先送死信再写库：死信发不出去就整条重试，不会丢。
     */
    void apply(ConsumerRecord<String, byte[]> message, TopicPartition partition, Producer<String, byte[]> dlq) {
        KafkaUsageSink.Batch batch = validate(message.value());
        UsageLogRepository.Deduped deduped = UsageLogRepository.dedupe(batch.records());
        if (!deduped.conflicts().isEmpty()) {
            conflicts.increment(deduped.conflicts().size());
            byte[] parked = json.writeValueAsBytes(new KafkaUsageSink.Batch(batch.instance(), deduped.conflicts(), Map.of()));
            deadLetter(dlq, partition, message, parked,
                    new UsageLogRepository.ConflictingDuplicateException(deduped.conflicts()));
        }
        UsageLogRepository.Saved saved = repository.saveBatch(deduped.kept(),
                batch.settledEarlier() == null ? Map.of() : batch.settledEarlier());
        batches.increment();
        inserted.increment(saved.inserted());
        try {
            quota.forgetSettlements(saved.settledNow());
        } catch (RuntimeException e) {
            // 账单已经入库：删不掉标记没关系（下次重建随账户消失），不能因此重试、重复处理这一批
            log.debug("could not forget settled markers: {}", e.getMessage());
        }
    }

    /**
     * 解析并检查结构：消息本身、records 列表、每条账单写库要用的字段（不能为 null、长度不超过列宽、数值不为负）、
     * settledEarlier 的键值。任何一项不对都抛 InvalidBatchException（或 JSON 解析异常），送死信。
     */
    KafkaUsageSink.Batch validate(byte[] value) {
        if (value == null || value.length == 0) {
            throw new InvalidBatchException("empty message");
        }
        KafkaUsageSink.Batch batch = json.readValue(value, KafkaUsageSink.Batch.class);
        if (batch == null) {
            throw new InvalidBatchException("message is JSON null");
        }
        if (batch.records() == null) {
            throw new InvalidBatchException("'records' is missing");
        }
        for (int i = 0; i < batch.records().size(); i++) {
            UsageRecord r = batch.records().get(i);
            String where = "records[" + i + "]";
            if (r == null) {
                throw new InvalidBatchException(where + " is null");
            }
            text(where + ".requestId", r.requestId(), 36);
            text(where + ".model", r.model(), 64);
            text(where + ".provider", r.provider(), 64);
            text(where + ".outcome", r.outcome(), 32);
            if (r.keyId() <= 0) {
                throw new InvalidBatchException(where + ".keyId is missing");
            }
            if (r.createdAt() == null) {
                throw new InvalidBatchException(where + ".createdAt is missing");
            }
            if (r.promptTokens() < 0 || r.completionTokens() < 0 || r.costMicros() < 0 || r.latencyMs() < 0) {
                throw new InvalidBatchException(where + " has a negative count, cost or latency");
            }
        }
        if (batch.settledEarlier() != null) {
            batch.settledEarlier().forEach((requestId, version) -> {
                if (requestId == null || requestId.isBlank() || version == null) {
                    throw new InvalidBatchException("'settledEarlier' has an empty request ID or version");
                }
            });
        }
        return batch;
    }

    private static void text(String field, String value, int max) {
        if (value == null || value.isBlank()) {
            throw new InvalidBatchException(field + " is missing");
        }
        if (value.length() > max) {
            throw new InvalidBatchException(field + " is longer than " + max);
        }
    }

    /**
     * 只有明确是"数据库暂时不可用"的异常才值得重试：连不上、超时、死锁、锁等待、事务提交失败。
     * 违反约束（DataIntegrityViolationException：列太长、非空列为 null）是数据的问题，重试结果一样；
     * 唯一索引冲突例外，那是两个消费者并发写同一批，重试时去重就能跳过。
     * 其他异常（解析、校验、空指针等代码或数据问题）一律不重试。
     */
    static boolean recoverable(Throwable e) {
        if (e instanceof org.springframework.dao.DuplicateKeyException) {
            // 再均衡时两个消费者同时写同一批：一个撞上唯一索引。重试一次，去重会发现已经写过
            return true;
        }
        if (e instanceof org.springframework.dao.DataIntegrityViolationException) {
            return false;
        }
        return e instanceof org.springframework.dao.DataAccessException
                || e instanceof org.springframework.transaction.TransactionException
                || e instanceof java.sql.SQLException;
    }

    private void deadLetter(Producer<String, byte[]> dlq, TopicPartition partition, ConsumerRecord<String, byte[]> message,
                            byte[] value, RuntimeException why) {
        var record = new ProducerRecord<>(deadLetterTopic, message.key(), value);
        String reason = why.getClass().getSimpleName() + ": " + why.getMessage();
        record.headers().add("x-error", reason.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        record.headers().add("x-source", (partition + "@" + message.offset())
                .getBytes(java.nio.charset.StandardCharsets.UTF_8));
        try {
            dlq.send(record).get(10, java.util.concurrent.TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while parking a usage batch", e);
        } catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException e) {
            // 死信也发不出去：不能跳过（会丢账单），当作可恢复，退回位移重试
            throw new org.springframework.dao.TransientDataAccessResourceException(
                    "could not park a usage batch in " + deadLetterTopic, e);
        }
        deadLetters.increment();
        log.error("usage batch {}@{} moved to {}: {}", partition, message.offset(), deadLetterTopic, reason);
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public synchronized void start() {
        if (running) {
            return;
        }
        running = true;
        worker = Thread.ofVirtual().name("kafka-usage-consumer").start(this::run);
    }

    @Override
    public void stop() {
        Thread w;
        synchronized (this) {
            running = false;
            Consumer<String, byte[]> c = consumer;
            if (c != null) {
                c.wakeup();
            }
            w = worker;
        }
        if (w != null) {
            w.interrupt(); // 可能正在退避睡眠
            try {
                w.join(10_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }
}
