# 监控

```bash
docker compose --profile monitoring up -d     # MySQL、Redis、Prometheus（:9090）、Grafana（:3000）
./mvnw spring-boot:run
```

打开 http://localhost:3000 ，看板 **LLM Gateway** 已经自动加载（免登录只读；管理员 admin/admin）。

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
| `gateway_usage_journal_append_failures_total` | counter | | 追加失败（磁盘写不进去）：真正丢失的账单 |
| `gateway_quota_reservations_released_total` | counter | | 超时没结算、被退回的预扣（通常意味着有网关进程被强杀） |
| `resilience4j_circuitbreaker_state` | gauge | name, state | 每个上游和 Redis 的熔断状态 |

以及 Spring Boot 自带的 JVM、Tomcat、HikariCP 连接池指标。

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
| 计费数据丢失 | `increase(gateway_usage_journal_append_failures_total[5m]) > 0` |
| 用量写库积压 | `max(gateway_usage_journal_lag_bytes) > 10e6` |
