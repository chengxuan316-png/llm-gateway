package com.sean.llm_gateway.quota;

import java.util.List;
import java.util.Map;

/**
 * 本地日志里已经确定结局的账单（结算结果已经配对好，redis_pending 和 redis_version 已经定了）交给谁。
 *
 * 默认（没有这个 bean）直接写 MySQL（{@link UsageLogRepository#saveBatch}）。gateway.usage.sink=kafka 时交给 Kafka，
 * 由消费者写 MySQL（见 KafkaUsageSink、KafkaUsageConsumer）。
 *
 * 约定：write 正常返回，表示这一批已经可靠地交出去了（MySQL 提交了，或 Kafka 所有同步副本都确认了），
 * 写库线程才推进检查点、删本地日志段；抛异常就从同一个位置重试。所以同一批可能交两次，接收方要按 request_id 幂等。
 */
public interface UsageSink {

    /**
     * @param records        这一批账单
     * @param settledEarlier 之前已经按待对账写出去、后来才收到结算结果的请求 → 扣在哪个余额版本上
     */
    void write(List<UsageRecord> records, Map<String, Long> settledEarlier);
}
