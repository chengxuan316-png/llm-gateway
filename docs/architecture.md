# 架构

一个 OpenAI 兼容的 LLM 网关：调用方只拿一个虚拟 key，网关负责鉴权、限流、计费、路由到多家模型厂商、失败切换和观测。
Java 21 + Spring Boot 4，请求线程是虚拟线程；Redis 放限流计数和实时余额，MySQL 放 key、账单和权威余额。

## 部署

```mermaid
flowchart LR
    subgraph clients[调用方]
        A1[行程规划后端<br/>X-Gateway-Client: travel-web]
        A2[其他服务 / SDK]
        OPS[运维：控制台 /console]
    end

    LB[Nginx<br/>轮询]

    subgraph gw[网关实例 ×N（无状态，各自一份本地预写日志）]
        G1[gw-1]
        G2[gw-2]
        G3[gw-3]
    end

    subgraph data[共享状态]
        R[(Redis<br/>限流窗口、账户 hash、<br/>在途预扣、实例心跳、<br/>缓存失效 / 路由变更通知)]
        M[(MySQL<br/>api_keys、usage_logs、<br/>model_routes、Flyway 迁移)]
        K[(Kafka（可选）<br/>账单 topic + 死信 topic)]
    end

    subgraph up[模型厂商]
        U1[OpenAI 兼容<br/>OpenAI / DeepSeek]
        U2[Anthropic]
    end

    OBS[Prometheus / Grafana<br/>OTel → Tempo]

    A1 & A2 --> LB --> G1 & G2 & G3
    OPS --> LB
    G1 & G2 & G3 --> R
    G1 & G2 & G3 --> M
    G1 & G2 & G3 -.账单（sink=kafka）.-> K -.消费者写库.-> M
    G1 & G2 & G3 --> U1 & U2
    G1 & G2 & G3 -.指标、调用链.-> OBS
```

- **网关实例无状态**，可以随便加减；唯一的本地状态是计费预写日志（每个实例一个目录，进程重启后从检查点接着写库）。
- **Redis 是快路径，MySQL 是权威**：Redis 里的余额随时可以从 MySQL 重建（带版本号），丢了不丢钱，只是下一个请求多一次重建。
- **Kafka 可选**：默认账单由写库线程直接写 MySQL；打开后先发 Kafka（有副本），由消费者写库，机器整个丢失时只丢一个批次。

## 一个请求经过什么

```mermaid
sequenceDiagram
    autonumber
    participant C as 调用方
    participant G as 网关（虚拟线程）
    participant R as Redis
    participant U as 上游厂商
    participant J as 本地预写日志
    participant W as 写库线程
    participant DB as MySQL / Kafka

    C->>G: POST /v1/chat/completions（Bearer sk-gw-…）
    G->>G: 鉴权（Caffeine → Redis → MySQL）
    G->>G: 舱壁：全局 / 每个 key 的并发名额
    G->>R: admit.lua：RPM、TPM、余额预扣（一次原子执行）
    R-->>G: 放行 / 429 + Retry-After / 402
    G->>G: 路由表快照 → 候选上游顺序（权重 / 延迟）
    loop 每个候选上游（熔断器、上游舱壁）
        G->>U: 请求（协议转换：OpenAI ↔ Anthropic）
        U-->>G: 首字节 / 首个事件，或失败 → 换下一个
    end
    G-->>C: 流式转发（SSE），客户端断开就停
    G->>J: 记账（fsync，组提交）
    G->>R: settle.lua：按实际用量结算，留"已结算"标记
    G->>J: 追加结算结果（带余额版本）
    W->>J: 按批读出
    W->>DB: 写账单、扣 MySQL 余额（按 request_id 去重）
```

步骤 9–11 的顺序是计费一致性的核心："先记账、再扣钱"，任何一步崩溃都能恢复成"都收一次"或"都不收"。详见 [billing.md](billing.md)。

## 计费状态机

```mermaid
stateDiagram-v2
    [*] --> RESERVED: admit.lua 预扣
    RESERVED --> RELEASED: 请求失败 / 超时没结算（预扣退回）
    RESERVED --> DURABLE: 记账并 fsync
    DURABLE --> SETTLED: settle.lua 扣在当前余额版本上
    DURABLE --> PENDING: Redis 不可用 / 过了截止时间 / 余额被重建
    SETTLED --> PERSISTED: 写进 MySQL（版本没变）
    SETTLED --> PENDING: 写库时发现余额版本已落后
    PENDING --> RECONCILED: 对账：补进当前 Redis 余额（按标记幂等）
    PERSISTED --> [*]
    RECONCILED --> [*]
    RELEASED --> [*]
```

## 组件

| 包 | 主要类 | 做什么 |
|---|---|---|
| `api` | `ChatCompletionController`、`StreamWatchdog` | 请求主流程：舱壁、准入、选上游、失败切换、流式转发（首字超时、出字间隔超时）、结算 |
| `auth` | `ApiKeyAuthFilter`、`ApiKeyCache`、`ApiKeyService` | 虚拟 key 鉴权，三级缓存，Redis 发布订阅让各实例 200ms 内失效 |
| `quota` | `QuotaService` + `scripts/*.lua` | 限流和余额：admit / settle / reconcile / release / load_balance 五个 Lua 脚本 |
| | `UsageJournal`、`UsageLogWriter`、`UsageSettlement` | 计费预写日志（CRC32C、组提交、检查点）、写库线程、"先记账再结算" |
| | `UsageLogRepository`、`BalanceReconciler` | 账单入库（批内和库内去重）、余额重建（版本号）、对账 |
| | `DegradedLimiter`、`ClusterMembership` | Redis 不可用时的三级降级，按存活实例数分本地额度，防抖动 |
| | `KafkaUsageSink`、`KafkaUsageConsumer` | 可选的 Kafka 账单通道，死信 topic |
| `provider` | `ModelRouter`、`RoutePlan`、`RouteStore`、`RouteRefresher`、`UpstreamLatency` | 路由表（配置文件 + 数据库）、热更新、按权重或延迟选上游 |
| | `OpenAiAdapter`、`AnthropicAdapter` | 协议转换，流式事件互转 |
| `resilience` | `UpstreamHealth`、`RedisGuard`、`Bulkhead` | 每个上游和 Redis 的熔断器，三层并发隔离 |
| `admin` | `AdminKeyController`、`AdminModelController`、`AdminOverviewController` + `static/console` | 管理接口和控制台 |
| `metrics`、`api` | `GatewayMetrics`、`GatewayTracing` | Micrometer 指标、OTel 调用链 |

## 关键设计决策

| 问题 | 选择 | 为什么 / 代价 | 详见 |
|---|---|---|---|
| 线程模型 | 虚拟线程 | 一个流式请求要等上游 10 秒，平台线程 200 个就把吞吐卡在 18.5 req/s；虚拟线程 4 倍吞吐、OS 线程 52 个。代价：同步原语里的 pinning、需要舱壁限制别的资源 | [benchmark.md](benchmark.md)、[benchmark-threads.md](benchmark-threads.md) |
| 限流 | Redis Lua 滑动窗口 + 预占 token | 多实例共享计数，一次原子执行；TPM 先按估算预占、结束后按实际修正 | [README](../README.md) |
| 计费一致性 | 本地预写日志 + "先记账再扣钱" + 版本化余额 + 幂等对账 | 不引入分布式事务；任何崩溃点都能恢复，29 个故障注入实验验证。代价：每个计费请求多约 0.1ms fsync | [billing.md](billing.md) |
| 结算标记 | 和余额放在同一个 Redis hash，无过期时间 | 标记不会"单独丢失"导致重复扣费；丢只能整个账户一起丢，然后从 MySQL 重建 | [billing.md](billing.md#redis-里一个-key-的账户) |
| Redis 故障 | 三级降级（拒绝 / 本地额度 / 放行），每个 key 可配，防抖动 | 本地额度按存活实例数分，应急预算按小时算；长时间或频繁降级暂停计费 key | [degradation.md](degradation.md) |
| 上游变慢 | 熔断器 + 三层舱壁 | 熔断管"失败"，舱壁管"慢"；挂住的上游只占满自己的名额 | [bulkhead.md](bulkhead.md) |
| 路由 | 配置文件为底、数据库覆盖，不可变快照整体替换 | 不重启改路由；密钥只在配置文件里；发布订阅 + 轮询，版本只往前走 | [routing.md](routing.md) |
| 账单通道 | 默认直写 MySQL，可选 Kafka | Kafka 不放在请求路径上（等副本确认太慢），只做本地日志之后的第二道 | [billing.md](billing.md#可插拔的账单存储kafka) |

## 验证方式

| 层次 | 怎么验证 | 规模 |
|---|---|---|
| 单元 / 集成 | JUnit 5 + Testcontainers（真实 MySQL、Redis、Kafka） | 220 个测试；覆盖率 行 91%、分支 79%、计费核心 92%（门槛 85% / 70% / 87%） |
| 故障注入 | 在计费流程每一步注入崩溃、断电、Redis / MySQL 故障，核对三条不变量 | 29 个实验 + 40 轮随机组合 |
| 多实例 | 3 个网关 + Nginx：限流、超扣、kill -9、充值并发、降级 | 7 组实验 28 项检查 |
| 混沌 | 2 个网关压测中 pause Redis / MySQL、kill -9 | 6 个场景，最长 MySQL 断 150 秒 |
| 性能 | 虚拟 / 平台线程 A–G 矩阵、30 分钟长跑、舱壁对照 | 见 [报告](report-benchmark.md) |
| CI | 测试 + 覆盖率门槛 → 镜像启动冒烟 → 跨项目 AI 助手端到端 | `.github/workflows/ci.yml` |

故障与恢复的完整清单见 [report-recovery.md](report-recovery.md)。
