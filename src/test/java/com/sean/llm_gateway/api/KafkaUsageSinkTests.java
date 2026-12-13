package com.sean.llm_gateway.api;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.function.BooleanSupplier;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.PortBinding;
import com.github.dockerjava.api.model.Ports;

import com.sean.llm_gateway.auth.ApiKeyService;
import com.sean.llm_gateway.quota.KafkaUsageSink;
import com.sean.llm_gateway.quota.QuotaService;
import com.sean.llm_gateway.quota.UsageLogWriter;

import io.micrometer.core.instrument.MeterRegistry;

/**
 * 账单经 Kafka 写进 MySQL（gateway.usage.sink=kafka）：
 *   - 完整链路：计费请求 → 本地日志 → Redis 结算 → Kafka → 消费者写库，两本账一致；
 *   - 同一批被投递两次（发送超时以为失败、重发），不重复记账；
 *   - Kafka 暂时不可用：账单留在本地日志里，恢复后补发，一条不少。
 */
class KafkaUsageSinkTests extends GatewayTestSupport {

    /**
     * 单节点 KRaft 的 Kafka。不用 Testcontainers 的 KafkaContainer：它在容器里用 hostname -i 拼内部监听地址，
     * 在没有容器网络的环境（比如这次跑测试的沙箱）里拿到 0.0.0.0，Kafka 拒绝启动。
     * 这里固定一个宿主机端口，对外直接公布 localhost:端口。
     */
    static final int PORT = freePort();
    @SuppressWarnings("resource")
    static final GenericContainer<?> KAFKA = new GenericContainer<>("apache/kafka:3.9.0")
            .withEnv(Map.of(
                    "KAFKA_NODE_ID", "1",
                    "KAFKA_PROCESS_ROLES", "broker,controller",
                    "KAFKA_LISTENERS", "PLAINTEXT://:9092,CONTROLLER://:9093",
                    "KAFKA_ADVERTISED_LISTENERS", "PLAINTEXT://localhost:" + PORT,
                    "KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER",
                    "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP", "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
                    "KAFKA_CONTROLLER_QUORUM_VOTERS", "1@localhost:9093",
                    "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1",
                    "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1",
                    "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1"))
            .withCreateContainerCmdModifier(cmd -> cmd.getHostConfig().withPortBindings(new PortBinding(
                    Ports.Binding.bindPort(PORT), new ExposedPort(9092))))
            .waitingFor(Wait.forLogMessage(".*Transitioning from RECOVERY to RUNNING.*", 1)
                    .withStartupTimeout(Duration.ofMinutes(2)));

    static {
        KAFKA.start();
    }

    private static String bootstrapServers() {
        return "localhost:" + PORT;
    }

    private static int freePort() {
        try (java.net.ServerSocket socket = new java.net.ServerSocket(0)) {
            return socket.getLocalPort();
        } catch (java.io.IOException e) {
            throw new IllegalStateException(e);
        }
    }

    @DynamicPropertySource
    static void kafkaProperties(DynamicPropertyRegistry registry) {
        registry.add("gateway.usage.sink", () -> "kafka");
        registry.add("gateway.usage.kafka.bootstrap-servers", KafkaUsageSinkTests::bootstrapServers);
        registry.add("gateway.usage.kafka.topic", () -> "usage-test");
        registry.add("gateway.usage.kafka.send-timeout", () -> "3s");
    }

    private static final long START = 10_000_000L;

    @Autowired
    JdbcTemplate jdbc;
    @Autowired
    StringRedisTemplate redis;
    @Autowired
    MeterRegistry meters;
    @Autowired
    UsageLogWriter writer;
    @Autowired
    tools.jackson.databind.json.JsonMapper mapper;

    @Test
    void billsTravelThroughKafkaAndTheLedgersAgree() throws Exception {
        ApiKeyService.CreatedKey key = apiKeyService.create(new ApiKeyService.KeySpec("kafka", null, null, null, START));
        for (int i = 0; i < 6; i++) {
            HttpResponse<String> response = client.send(request(key.key(), i % 2 == 0), HttpResponse.BodyHandlers.ofString());
            assertThat(response.statusCode()).isEqualTo(200);
        }
        await(() -> rows(key.id()) == 6 && pending(key.id()) == 0);
        assertThat(meters.counter("gateway.usage.kafka.sent", "unit", "records").count()).isGreaterThanOrEqualTo(6);
        assertThat(meters.counter("gateway.usage.kafka.consumed", "unit", "inserted").count())
                .isGreaterThanOrEqualTo(6);
        assertLedgersAgree(key.id());
    }

    @Test
    void aBatchDeliveredTwiceIsBilledOnce() throws Exception {
        ApiKeyService.CreatedKey key = apiKeyService.create(new ApiKeyService.KeySpec("kafka-dup", null, null, null, START));
        assertThat(client.send(request(key.key(), false), HttpResponse.BodyHandlers.ofString()).statusCode())
                .isEqualTo(200);
        await(() -> rows(key.id()) == 1);
        long balance = databaseBalance(key.id());

        // 把同一条账单原样再发两次（模拟：发送其实成功了，但等确认时超时，写库线程重发）
        Map<String, Object> row = jdbc.queryForMap(
                "SELECT request_id FROM usage_logs WHERE key_id = ?", key.id());
        var record = new com.sean.llm_gateway.quota.UsageRecord(
                (String) row.get("request_id"), key.id(), true, "gpt-test", "stub-openai", false, 200, "OK",
                10, 5, false, 20, null, 1, java.time.LocalDateTime.now(), false, 1, null, null, null, null, null, null,
                null, false);
        byte[] value = mapper.writeValueAsBytes(new KafkaUsageSink.Batch("replay", java.util.List.of(record), Map.of()));
        double before = meters.counter("gateway.usage.kafka.consumed", "unit", "batches").count();
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers());
        try (var producer = new KafkaProducer<>(props, new StringSerializer(), new ByteArraySerializer())) {
            producer.send(new ProducerRecord<>("usage-test", "replay", value)).get();
            producer.send(new ProducerRecord<>("usage-test", "replay", value)).get();
        }
        await(() -> meters.counter("gateway.usage.kafka.consumed", "unit", "batches").count() >= before + 2);
        assertThat(rows(key.id())).isEqualTo(1);
        assertThat(databaseBalance(key.id())).isEqualTo(balance);
    }

    @Test
    void anUnreadableBatchGoesToTheDeadLetterTopicAndDoesNotBlockThePartition() throws Exception {
        ApiKeyService.CreatedKey key = apiKeyService.create(new ApiKeyService.KeySpec("kafka-poison", null, null, null, START));
        double parked = meters.counter("gateway.usage.kafka.dead.letters").count();
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers());
        // 和网关的批次用同一个分区（key 一样会进同一个分区）：坏消息排在真账单前面
        try (var producer = new KafkaProducer<>(props, new StringSerializer(), new ByteArraySerializer())) {
            // 之前只有第一种进死信，后三种能通过 JSON 解析、写库时空指针，被当成数据库错误无限重试
            for (String poison : List.of("{not json", "{}", "null", "{\"records\":null}")) {
                for (int p = 0; p < 6; p++) {
                    producer.send(new ProducerRecord<>("usage-test", p, "poison", poison.getBytes())).get();
                }
            }
        }
        await(() -> meters.counter("gateway.usage.kafka.dead.letters").count() >= parked + 24);
        // 死信里是原样的消息，带着错误原因
        Properties consumerProps = new Properties();
        consumerProps.put(org.apache.kafka.clients.consumer.ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers());
        consumerProps.put(org.apache.kafka.clients.consumer.ConsumerConfig.GROUP_ID_CONFIG, "dlq-reader-" + System.nanoTime());
        consumerProps.put(org.apache.kafka.clients.consumer.ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        List<String> reasons = new java.util.ArrayList<>();
        try (var dlq = new org.apache.kafka.clients.consumer.KafkaConsumer<>(consumerProps,
                new org.apache.kafka.common.serialization.StringDeserializer(),
                new org.apache.kafka.common.serialization.StringDeserializer())) {
            dlq.subscribe(List.of("usage-test.dlq"));
            long deadline = System.currentTimeMillis() + 15_000;
            while (reasons.size() < 24 && System.currentTimeMillis() < deadline) {
                dlq.poll(java.time.Duration.ofMillis(500)).forEach(r -> reasons.add(r.value() + " -> "
                        + new String(r.headers().lastHeader("x-error").value())));
            }
        }
        assertThat(reasons).anyMatch(r -> r.startsWith("{} -> InvalidBatchException"));
        assertThat(reasons).anyMatch(r -> r.startsWith("null -> InvalidBatchException"));
        assertThat(reasons).anyMatch(r -> r.contains("'records' is missing"));
        assertThat(client.send(request(key.key(), false), HttpResponse.BodyHandlers.ofString()).statusCode())
                .isEqualTo(200);
        await(() -> rows(key.id()) == 1);
    }

    @Test
    void whenKafkaIsDownBillsWaitInTheJournal() throws Exception {
        ApiKeyService.CreatedKey key = apiKeyService.create(new ApiKeyService.KeySpec("kafka-down", null, null, null, START));
        var docker = KAFKA.getDockerClient();
        docker.pauseContainerCmd(KAFKA.getContainerId()).exec();
        try {
            for (int i = 0; i < 3; i++) {
                assertThat(client.send(request(key.key(), false), HttpResponse.BodyHandlers.ofString()).statusCode())
                        .as("requests are still served").isEqualTo(200);
            }
            Thread.sleep(4_000); // 超过发送超时：写库线程已经失败过
            assertThat(rows(key.id())).isZero();
            assertThat(writer.lagBytes()).as("the bills are waiting in the local journal").isPositive();
        } finally {
            docker.unpauseContainerCmd(KAFKA.getContainerId()).exec();
        }
        await(() -> rows(key.id()) == 3 && pending(key.id()) == 0);
        assertLedgersAgree(key.id());
    }

    private java.net.http.HttpRequest request(String key, boolean stream) {
        return java.net.http.HttpRequest.newBuilder(request("{}").uri())
                .header("Content-Type", "application/json").header("Authorization", "Bearer " + key)
                .POST(java.net.http.HttpRequest.BodyPublishers.ofString("{\"model\":\"gpt-test\",\"stream\":" + stream
                        + ",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}")).build();
    }

    private void assertLedgersAgree(long keyId) throws Exception {
        long billed = jdbc.queryForObject("SELECT COALESCE(SUM(cost_micros), 0) FROM usage_logs WHERE key_id = ?",
                Long.class, keyId);
        assertThat(databaseBalance(keyId)).isEqualTo(START - billed);
        await(() -> java.util.Objects.equals(QuotaService.redisBalance(redis, keyId), databaseBalance(keyId)));
    }

    private long databaseBalance(long keyId) {
        return jdbc.queryForObject("SELECT balance_micros FROM api_keys WHERE id = ?", Long.class, keyId);
    }

    private int rows(long keyId) {
        return jdbc.queryForObject("SELECT COUNT(*) FROM usage_logs WHERE key_id = ?", Integer.class, keyId);
    }

    private int pending(long keyId) {
        return jdbc.queryForObject("SELECT COUNT(*) FROM usage_logs WHERE key_id = ? AND redis_pending",
                Integer.class, keyId);
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 30_000;
        while (!condition.getAsBoolean()) {
            assertThat(System.currentTimeMillis()).as("condition not met in time").isLessThan(deadline);
            Thread.sleep(100);
        }
    }
}
