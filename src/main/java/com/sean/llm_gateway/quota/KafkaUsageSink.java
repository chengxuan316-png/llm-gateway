package com.sean.llm_gateway.quota;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.kafka.KafkaClientMetrics;
import tools.jackson.databind.json.JsonMapper;

/**
 * 把确定了结局的账单交给 Kafka（gateway.usage.sink=kafka），由 {@link KafkaUsageConsumer} 写 MySQL。
 *
 * 为什么要这个选项：只用本地日志时，账单在写进 MySQL 之前只有本机磁盘这一份，整台机器连盘丢了就丢；
 * MySQL 长时间不可用时，积压也只能堆在本机。交给 Kafka（acks=all，写进所有同步副本才算成功）之后：
 *   - 本地日志只需要保存"还没交给 Kafka"的那几百毫秒，机器丢失的窗口从"MySQL 不可用的整段时间"缩短到一个批次；
 *   - MySQL 挂了，账单在 Kafka 里排队（按保留时间，默认 7 天），网关不受影响；
 *   - 别的系统（对账、数据分析）可以订阅同一个 topic。
 * 代价：多一跳，账单出现在 MySQL 里会晚一点；多一个要运维的组件。
 *
 * 消息：一批一条（这一批的账单 + 之前待对账、后来收到结算结果的请求），key 是本实例的 ID，
 * 所以同一个实例的批次进同一个分区、按顺序被消费（"先写待对账、后补结算结果"的顺序不会乱）。
 *
 * 发送失败（Kafka 不可用、超时）就抛异常：写库线程不推进检查点，稍后从同一个位置重发。可能重复发送，
 * 消费者按 request_id 去重。生产者开了幂等（enable.idempotence），Kafka 自己重试也不会在分区里产生重复。
 */
@Component
@ConditionalOnProperty(name = "gateway.usage.sink", havingValue = "kafka")
public class KafkaUsageSink implements UsageSink, DisposableBean {

    private static final Logger log = LoggerFactory.getLogger(KafkaUsageSink.class);

    /** 消息内容：一批账单 */
    public record Batch(String instance, List<UsageRecord> records, Map<String, Long> settledEarlier) {
    }

    private final KafkaProducer<String, byte[]> producer;
    private final KafkaClientMetrics metrics;
    private final JsonMapper json;
    private final String topic;
    private final String instance = UUID.randomUUID().toString();
    private final Duration sendTimeout;
    private final Counter batches;
    private final Counter records;

    public KafkaUsageSink(JsonMapper json, MeterRegistry meters,
                          @Value("${gateway.usage.kafka.bootstrap-servers}") String bootstrapServers,
                          @Value("${gateway.usage.kafka.topic}") String topic,
                          @Value("${gateway.usage.kafka.partitions}") int partitions,
                          @Value("${gateway.usage.kafka.replication-factor}") short replicationFactor,
                          @Value("${gateway.usage.kafka.send-timeout}") Duration sendTimeout) {
        this.json = json;
        this.topic = topic;
        this.sendTimeout = sendTimeout;
        createTopic(bootstrapServers, topic, partitions, replicationFactor);
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.ACKS_CONFIG, "all");                 // 所有同步副本都写进去才算成功
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);     // 生产者重试不会在分区里产生重复
        props.put(ProducerConfig.LINGER_MS_CONFIG, 5);
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "gzip");     // 账单是重复度很高的 JSON
        props.put(ProducerConfig.MAX_REQUEST_SIZE_CONFIG, 4 * 1024 * 1024);
        int requestTimeout = (int) Math.max(1_000, sendTimeout.toMillis() / 2);
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, requestTimeout);
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, (int) sendTimeout.toMillis() + 10);
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, sendTimeout.toMillis());
        props.put(ProducerConfig.CLIENT_ID_CONFIG, "llm-gateway-usage-" + instance.substring(0, 8));
        this.producer = new KafkaProducer<>(props, new StringSerializer(), new ByteArraySerializer());
        this.metrics = new KafkaClientMetrics(producer);
        this.metrics.bindTo(meters);
        this.batches = Counter.builder("gateway.usage.kafka.sent").tag("unit", "batches").register(meters);
        this.records = Counter.builder("gateway.usage.kafka.sent").tag("unit", "records").register(meters);
        log.info("usage records go to Kafka topic '{}' at {}", topic, bootstrapServers);
    }

    @Override
    public void write(List<UsageRecord> batch, Map<String, Long> settledEarlier) {
        byte[] value = json.writeValueAsBytes(new Batch(instance, batch, settledEarlier));
        try {
            producer.send(new ProducerRecord<>(topic, instance, value))
                    .get(sendTimeout.toMillis() + 1_000, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while sending usage records to Kafka", e);
        } catch (ExecutionException | TimeoutException e) {
            throw new IllegalStateException("could not send usage records to Kafka: "
                    + (e.getCause() == null ? e : e.getCause()).getMessage(), e);
        }
        batches.increment();
        records.increment(batch.size());
    }

    /** topic 不存在就建（生产环境通常关掉自动建 topic）。建不了（没权限、Kafka 还没起来）只打日志：发送时自然会失败重试 */
    private static void createTopic(String bootstrapServers, String topic, int partitions, short replicationFactor) {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 10_000);
        props.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 5_000);
        try (Admin admin = Admin.create(props)) {
            // 死信 topic：消费者读不懂的批次放这里，等人工处理（见 KafkaUsageConsumer）
            for (NewTopic t : List.of(new NewTopic(topic, partitions, replicationFactor),
                    new NewTopic(topic + ".dlq", 1, replicationFactor))) {
                try {
                    admin.createTopics(List.of(t)).all().get(15, TimeUnit.SECONDS);
                    log.info("created Kafka topic '{}' ({} partitions, replication {})", t.name(), t.numPartitions(),
                            replicationFactor);
                } catch (ExecutionException e) {
                    if (!(e.getCause() instanceof TopicExistsException)) {
                        log.warn("could not create Kafka topic '{}': {}", t.name(), e.getCause().getMessage());
                    }
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (TimeoutException e) {
            log.warn("timed out creating Kafka topic '{}'", topic);
        }
    }

    @Override
    public void destroy() {
        metrics.close();
        producer.close(Duration.ofSeconds(5));
    }
}
