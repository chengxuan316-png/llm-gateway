# 监控

```bash
docker compose --profile monitoring up -d     # MySQL、Redis、Prometheus（:9090）、Tempo（:3200，OTLP :4318）、Grafana（:3000）
./mvnw spring-boot:run
```

打开 http://localhost:3000 ，看板 **LLM Gateway** 已经自动加载（免登录只读；管理员密码见本机 .env 的 GRAFANA_ADMIN_PASSWORD）。

![grafana](grafana.png)

## 指标

网关在 `/actuator/prometheus` 暴露这些指标：

| 指标 | 类型 | 标签 | 用途 |
|---|---|---|---|
| `gateway_requests_total` | counter | model, provider, stream, outcome, status | QPS、错误率 |
| `gateway_request_duration_seconds` | histogram | model, provider, stream | 总耗时 P50/P99 |
| `gateway_ttft_seconds` | histogram | model, provider | 首 token 延迟（只统计流式） |
| `gateway_tokens_total` | counter | model, type | token 用量 |
| `gateway_cost_micros_total` | counter | model | 费用 |
| `gateway_failovers_total` | counter | model | 发生了失败切换的请求 |
| `gateway_inflight_requests` | gauge | | 正在处理的请求数（流式请求持续到结束） |
| `gateway_usage_journal_lag_bytes` | gauge | | 用量预写日志里还没写进数据库的字节数（数据库故障时上涨） |
| `gateway_usage_journal_append_seconds` | summary | quantile | 请求线程追加用量记录的耗时 |
| `gateway_usage_journal_append_failures_total` | counter | | 追加失败（磁盘写不进去），这些记录改为同步写数据库 |
| `gateway_usage_database_fallbacks_total` | counter | | 因为日志坏了、直接写进数据库的记录 |
| `gateway_usage_lost_total` / `gateway_usage_lost_micros_total` | counter | | 日志和数据库都存不进去的账单（这些请求不在 Redis 扣钱） |
| `gateway_billing_accepting` | gauge | | 1 正常；0 表示账单存不进去，计费 key 的请求正在被拒绝 |
| `gateway_usage_journal_not_durable_total` | counter | | fsync 超过 1 秒、没等落盘就结算的计费记录 |
| `gateway_quota_reservations_released_total` | counter | | 超时没结算、被退回的预扣（通常意味着有网关进程被强杀） |
| `gateway_quota_admit_degraded_total` | counter | | Redis 不可用时放行的请求（没经过 Redis 的限流和余额检查） |
| `gateway_quota_degraded_total` | counter | decision | 降级准入的决定：allowed / rejected（本地额度用完）/ paused（应急预算用完或故障太久） |
| `gateway_cluster_instances` | gauge | | 存活的网关实例数（Redis 不可用时是故障前看到的值），降级时按它分本地额度 |
| `gateway_usage_journal_backlog_age_seconds` | gauge | | 最老一条还没写进数据库的记录等了多久 |
| `gateway_usage_journal_disk_used_percent` | gauge | | 本地日志所在磁盘的使用率 |
| `gateway_usage_journal_corrupt_lines_total` | counter | | 校验和对不上的日志行（磁盘或文件系统损坏），已挪到 bad-lines.jsonl |
| `gateway_usage_journal_corrupt_checkpoints_total` | counter | | 检查点损坏、从最老的段重放的次数 |
| `gateway_quota_reconcile_applied_total` / `..._skipped_total` | counter | | 对账补进 Redis 的 / 发现已经补过而跳过的 |
| `resilience4j_circuitbreaker_state` | gauge | name, state | 每个上游和 Redis 的熔断状态 |
| `gateway_quota_degraded_episodes_total` | counter | | Redis 故障次数（恢复滞后期内的抖动算一次）；涨得快而每次很短就是抖动 |
| `gateway_quota_degraded_time_seconds_total` | counter | | 累计降级时间 |
| `gateway_quota_degraded_active` | gauge | | 1 表示正在降级 |
| `gateway_bulkhead_active` / `_limit` / `_waiting` | gauge | scope, name | 舱壁的在途数、上限、排队数（全局和每个上游） |
| `gateway_bulkhead_rejected_total` | counter | scope, name | 被舱壁拒绝的请求（key 这一层 name 为 `-`，不按 key 打标签） |
| `gateway_bulkhead_wait_seconds` | timer | | 等名额花的时间 |
| `gateway_routing_version` | gauge | | 本实例正在用的路由表版本；各实例应该几秒内一致 |
| `gateway_usage_kafka_sent_total` / `_consumed_total` | counter | unit | 账单经 Kafka 时发出 / 消费的批次和条数 |
| `gateway_usage_kafka_consume_failures_total` | counter | | 消费者写库失败（会重试） |
| `gateway_usage_kafka_dead_letters_total` | counter | | 读不懂、转到死信 topic 的批次，大于 0 必须人工处理 |
| `gateway_usage_conflicting_duplicates_total` | counter | | 同一个 request_id、计费内容不同的记录（已送死信或挪到 `conflicting-duplicates.jsonl`），大于 0 必须人工处理 |
| `gateway_usage_kafka_consumer_restarts_total` | counter | | 消费线程出意外、重建客户端的次数 |
| `gateway_usage_kafka_consumer_running` | gauge | | 1 正在消费；0 表示消费线程已经退出 |

以及 Spring Boot 自带的 JVM、Tomcat、HikariCP 连接池指标。

## 调用链

指标回答"整体慢不慢"，调用链回答"这一次为什么慢"。网关为每个请求记一棵 span 树，用 OTLP 发给 Tempo，在 Grafana 里看：

```bash
TRACING_EXPORT=true ./mvnw spring-boot:run    # 默认不导出：没开 Tempo 时导出器会一直报连不上
```

| span | 含义 | 标签 |
|---|---|---|
| `http post /v1/chat/completions` | 整个请求（Spring MVC 自动建） | `gateway.request_id`、`gateway.model`、`gateway.provider`、`gateway.client`、`gateway.outcome`、`gateway.attempts` |
| `gateway.auth` | 查虚拟 key（Caffeine → Redis → MySQL） | `found` |
| `gateway.quota.admit` | 限流和预扣，下面挂着 Redis 脚本调用 | `decision` |
| `gateway.upstream.attempt` | 每个上游一次尝试；切换时有几次就有几段 | `provider`、`upstream_model`、`attempt`、`http.status`、`result` |
| `gateway.upstream.first_event` | 流式请求等上游第一个有效事件 | `result`：`output` / `timed_out` / `ended_before_output` |
| `gateway.relay` | 把上游的输出转给客户端 | `provider`、`stream`、`outcome` |
| `gateway.settle` | 结算、写用量日志 | |

- **接在调用方下面**：请求带了 W3C `traceparent`，网关的 span 就挂在调用方的 span 下面。旅行助手的一轮对话、它的每次模型调用、网关里的每次上游尝试、工具和求解器，都在同一棵树里。
- **传给上游**：每次尝试都把 `traceparent` 发给上游，父 span 是这次尝试；上游如果也做追踪，可以接上。
- **日志里有 trace ID**：日志行里的 `[traceId-spanId]` 就是它，从日志能直接跳到 trace。
- **查找**：Grafana → Explore → Tempo，TraceQL 里直接贴 trace ID；或者按请求 ID 搜：`{ span.gateway.request_id = "<X-Request-Id>" }`。
- **采样**：默认全采（`TRACING_SAMPLING=1.0`），本地开发够用；生产流量大时应调低。

## 设计取舍

- **直方图而不是客户端算好的分位数**：Prometheus 端用 `histogram_quantile` 算 P99，多个网关实例的直方图可以先相加再算；客户端各自算好的 P99 没法跨实例合并。
- **控制标签基数**：Prometheus 给每种标签组合存一条时间序列。API key、请求 id、客户端随便填的模型名都不进标签，不认识的模型统一记成 `unknown`（有测试覆盖），否则有人换着名字请求就能把 Prometheus 撑爆。按 key 的用量查 `usage_logs` 表或 `GET /admin/keys/{id}/usage`。
- **TTFT 单独统计**：流式场景下用户感知的是"多久看到第一个字"，总耗时主要由输出长度决定，对排查网关问题意义不大。

## 值得设告警的地方

| 告警 | 表达式 |
|---|---|
| 错误率 > 5% | `sum(rate(gateway_requests_total{outcome!="OK"}[5m])) / sum(rate(gateway_requests_total[5m])) > 0.05` |
| 上游连着不出字 | `sum by (provider) (increase(gateway_requests_total{outcome="UPSTREAM_STALLED"}[5m])) > 0` |
| TTFT P99 > 5 秒 | `histogram_quantile(0.99, sum by (le) (rate(gateway_ttft_seconds_bucket[5m]))) > 5` |
| 有上游熔断 | `max(resilience4j_circuitbreaker_state{state="open"}) == 1` |
| 计费数据丢失 | `increase(gateway_usage_lost_total[5m]) > 0` |
| 计费请求被暂停 | `min(gateway_billing_accepting) == 0` |
| 日志写不进去（在走数据库） | `increase(gateway_usage_journal_append_failures_total[5m]) > 0` |
| 用量写库积压 | `max(gateway_usage_journal_lag_bytes) > 10e6` |
| 账单等待入库太久 | `max(gateway_usage_journal_backlog_age_seconds) > 300` |
| 日志磁盘快满 | `max(gateway_usage_journal_disk_used_percent) > 80` |
| 日志损坏 | `increase(gateway_usage_journal_corrupt_lines_total[1h]) > 0` |
| Redis 降级中 | `increase(gateway_quota_degraded_total[1m]) > 0` |
| Redis 抖动 | `increase(gateway_quota_degraded_episodes_total[10m]) > 3` |
| 舱壁在拒绝 | `sum by (scope, name) (increase(gateway_bulkhead_rejected_total[5m])) > 0` |
| 路由表各实例不一致 | `max(gateway_routing_version) - min(gateway_routing_version) > 0`（持续 1 分钟） |
| 账单进了死信 | `increase(gateway_usage_kafka_dead_letters_total[5m]) > 0` |
| 冲突的重复账单 | `increase(gateway_usage_conflicting_duplicates_total[5m]) > 0` |
| Kafka 消费者停了 | `min(gateway_usage_kafka_consumer_running) == 0` |
