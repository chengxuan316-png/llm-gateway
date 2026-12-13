# LLM Gateway

一个面向大模型 API 的网关：对外提供 **OpenAI 兼容接口**，对内统一接入 OpenAI、Claude、DeepSeek 等厂商，负责**鉴权、限流、计费、路由、熔断与失败切换、监控**。

Java 21 · Spring Boot 4 · **虚拟线程** · MySQL · Redis（Lua）· Caffeine · Resilience4j · Prometheus / Grafana · OpenTelemetry / Tempo · Testcontainers

## 文档入口

- [架构](docs/architecture.md)：部署图、请求时序、计费状态机、组件和关键设计决策
- [压测报告](docs/report-benchmark.md)：虚拟 / 平台线程、A–G 资源矩阵、30 分钟长跑、舱壁对照、刷盘策略
- [故障恢复报告](docs/report-recovery.md)：进程崩溃、Redis、MySQL、磁盘、上游、客户端、Kafka、并发竞态，每一项怎么恢复、用什么验证

## 核心数据

约 10 秒的流式长响应，800 并发，同一份代码只切换 `spring.threads.virtual.enabled`（[完整压测报告](docs/benchmark.md)）：

| | 平台线程（Tomcat 200） | 虚拟线程 |
|---|---|---|
| 吞吐量 | 18.5 req/s | **73.8 req/s（4 倍）** |
| 首 token 延迟 P99 | 32.9 s | **0.64 s** |
| JVM 线程数 | 235 | **35** |

![benchmark](docs/benchmark.png)

- **网关自身开销**：鉴权 + 限流 + 计费 + 格式转换整条链路，首 token 延迟只增加约 10ms
- **限流准确**：50 个并发请求打 RPM=20 的 key，恰好放行 20 个；Redis 与 MySQL 的余额完全一致
- **高可用**：主上游注入 50% 故障，40 个请求全部成功；10 次调用后熔断，之后不再请求故障上游
- **Redis 故障**：鉴权和限流自动降级；熔断后不再等超时，单请求延迟从 0.7s 回到 0.14s；恢复后自动对账，断连前、断连中、恢复后的请求全部结算完，Redis 与 MySQL 余额一致，重复对账不重复扣费

## 真实调用方

[旅行规划项目](https://github.com/chengxuan316-png/smart-travel-itinerary-planner)的所有模型调用都经过这个网关：请求解析、攻略导入，以及一个工具调用型的行程助手（agent 循环在旅行后端，每条消息最多 8 轮工具调用）。旅行后端只持有一个网关虚拟 key，厂商 key、限流、计费和失败切换都在网关里；助手的每次回复都带上它这一轮调用的网关 `X-Request-Id`，能在网关日志和用量表里一一对上。工具调用（`tools` / `tool_calls` / `tool` 消息）对 OpenAI 兼容厂商原样透传，发给 Claude 时双向转换成 `tool_use` / `tool_result`，流式也一样；同一个助手因此能在 DeepSeek、GPT、Claude 之间切换，评测结果见旅行项目的 `backend/evals/results/SUMMARY.md`。

## 架构

```mermaid
flowchart LR
    C["客户端<br/>OpenAI SDK / curl"] -->|"Bearer sk-gw-…"| AUTH

    subgraph GW["LLM Gateway（每个请求一个虚拟线程）"]
        AUTH["鉴权 Filter"] --> QUOTA["限流 + 预扣费<br/>Redis Lua 原子脚本"]
        QUOTA --> ROUTE["路由：权重 + 熔断<br/>首个有效事件前失败切换"]
        ROUTE --> OA["OpenAI 适配器<br/>（透传）"]
        ROUTE --> AN["Anthropic 适配器<br/>（双向格式转换）"]
        USAGE["用量日志<br/>本地预写日志 + 批量写"]
        MET["Micrometer 指标"]
    end

    AUTH <-.->|"三级缓存"| KEYS[("Caffeine → Redis → MySQL<br/>虚拟 key")]
    OA --> P1["OpenAI / DeepSeek / …"]
    AN --> P2["Claude"]
    USAGE --> DB[("MySQL<br/>usage_logs + 余额")]
    MET -.->|"/actuator/prometheus"| MON["Prometheus → Grafana"]
```

一个请求的生命周期：

1. **鉴权**：`sk-gw-` 开头的虚拟 key，SHA-256 后按 Caffeine → Redis → MySQL 三级查询；禁用时通过 Redis 发布订阅让所有实例立即失效
2. **路由**：按模型名找到候选上游，按权重随机选首选，其余作为备用；不支持该请求的上游（如 Claude 不支持图片输入）直接跳过
3. **限流 + 预扣费**：一个 Lua 脚本原子地检查 RPM、TPM（滑动窗口）和余额，按 `max_tokens` 预占
4. **调上游**：429 / 5xx / 连接失败时切换下一个上游；流式请求还会先读到**第一个有效事件**（文字或工具调用）才选定上游，上游回了 200 却在那之前断开，或者 60 秒内一个字都没出（ping 不算），也会切换。一旦给客户端写出过内容就不再切换：之后上游沉默超过 30 秒，就结束这个流（`UPSTREAM_STALLED`），按已输出的部分结算一次；熔断的上游直接跳过
5. **转发**：适配器把上游的 SSE 事件逐个翻译成 OpenAI 格式，每个事件立即 flush；客户端断开时立刻取消上游请求
6. **记账，再结算**：用量（没有 usage 时用分词器估）先追加到本地预写日志并等 fsync 确认，再在 Redis 按真实用量退补预扣的 TPM 和费用；后台批量写库、与扣余额在同一个事务里；数据库挂多久都只是积压，恢复后从检查点接着写，按 `request_id` 去重保证只记一次账

## 功能

| 模块 | 能力 |
|---|---|
| 协议 | `POST /v1/chat/completions`（流式 / 非流式）、`GET /v1/models`；OpenAI ⇄ Anthropic 双向转换，含流式事件 |
| 鉴权 | 虚拟 key（只存哈希）、过期时间、禁用即时生效；缓存穿透、击穿、雪崩防护 |
| 限流 | 每个 key 的 RPM 和 TPM，Redis 滑动窗口计数器；429 响应头与 OpenAI 一致 |
| 计费 | 每个模型的输入 / 输出单价；预扣 + 结算；BigDecimal 计算、微美元存储；先记账、确认落盘再在 Redis 扣钱，任意一步之间崩溃或断电，两本账都只有"都收一次"和"都不收"两种结局（[说明](docs/billing.md)）；账单可选经 Kafka 写库（有副本，机器丢失只丢一个批次）；账单存不进去时暂停计费请求；中途断开时用分词器按已输出的文字计费，估算误差可评测；进程死后在途请求的预扣按截止时间自动退回 |
| 路由 | 多上游加权分流、备用上游（权重 0）、跨协议失败切换；动态路由：后台增改下线模型、改权重、回滚，不重启、各实例秒级一致；可按上游实时延迟挑首选（[说明](docs/routing.md)） |
| 容错 | 每个上游和 Redis 各一个熔断器；Redis 故障时三级降级：短时间按本地保守额度（按存活实例数分）和应急预算放行，时间长了暂停计费请求，每个 key 可选 FAIL_OPEN / LOCAL_FALLBACK / FAIL_CLOSED；Redis 反复抖动时恢复有 30 秒滞后、应急预算按小时算不按故障次数重置（[说明](docs/degradation.md)）；恢复后按请求 ID 幂等对账；三层并发隔离（全局、每个 key、每个上游），一个上游挂住只堆满它自己的名额（[说明](docs/bulkhead.md)） |
| 观测 | Prometheus 指标（QPS、延迟与 TTFT 直方图、token、费用、失败切换、熔断状态）+ 自动配置的 Grafana 看板；OpenTelemetry 调用链（鉴权、准入、每次上游尝试、等第一个事件、转发、结算各一段，接在调用方的 trace 下面，并用 `traceparent` 传给上游），存进 Tempo |
| 管理 | 控制台 `/console`：状态灯条（Redis、降级、计费、上游、并发、路由版本）、模型路由（拖权重、编辑、历史、回滚）、虚拟 key（创建、限额、充值、用量、禁用）、熔断器重置；同样的功能都有 REST 接口 |

## 快速开始

需要 JDK 21+ 和 Docker。

```bash
docker compose up -d                       # MySQL + Redis
java mock/MockLlm.java                     # 终端 1：模拟大模型（OpenAI 和 Claude 两种协议）
GATEWAY_ADMIN_TOKEN=dev-admin ./mvnw spring-boot:run    # 终端 2：网关

# 创建一个 key：每分钟 60 个请求，余额 5 美元（明文 key 只返回这一次）
curl localhost:8080/admin/keys -H 'X-Admin-Token: dev-admin' -H 'Content-Type: application/json' \
  -d '{"name":"demo","rpmLimit":60,"balanceUsd":5}'

# 用 OpenAI 格式调用；mock-claude 会被转换成 Claude 协议发给上游
curl -N localhost:8080/v1/chat/completions -H 'Authorization: Bearer <key>' \
  -d '{"model":"mock-claude","stream":true,"messages":[{"role":"user","content":"hi"}]}'
```

接真实厂商：设置 `DEEPSEEK_API_KEY` 或 `ANTHROPIC_API_KEY`，调用模型 `deepseek-flash` 或 `claude-haiku`。

更多：

- 控制台：http://localhost:8080/console ，输入 `GATEWAY_ADMIN_TOKEN`
- 账单经 Kafka：`docker compose --profile kafka up -d kafka`，启动网关时加 `GATEWAY_USAGE_SINK=kafka`（[说明](docs/billing.md#可插拔的账单存储kafka)）
- 监控：`docker compose --profile monitoring up -d`，打开 http://localhost:3000 （[说明](docs/monitoring.md)）
- 调用链：再加 `TRACING_EXPORT=true` 启动网关，在 Grafana 的 Explore → Tempo 里按 trace ID 查（[说明](docs/monitoring.md#调用链)）
- 失败切换演示：`java -Dfail-rate=0.5 mock/MockLlm.java` 加上 `java -Dport=9001 mock/MockLlm.java`，调用 `mock-gpt-ha`
- 压测：`bench/run-benchmark.sh virtual && bench/run-benchmark.sh platform`（[报告](docs/benchmark.md)）；更全的对照组（平台线程 200/800/1200、并发拐点、Redis 故障、单/三实例、30 分钟长跑、刷盘策略）：`bench/run-all-experiments.sh`（[设计](docs/benchmark-plan.md)）；虚拟线程 / 平台线程 / 资源占用矩阵（TTFT P50/P95/P99、CPU、堆、RSS、GC、OS 线程、FD）：`bench/threads-matrix.sh`（[结果](docs/benchmark-threads.md)）；舱壁对照：`bench/bulkhead-experiment.sh`（[结果](docs/bulkhead.md#对照实验benchbulkhead-experimentsh)）
- token 估算误差：`eval/token_estimate.py`（[说明](docs/billing.md#没有-usage-时的-token-估算)）

## 测试

```bash
./mvnw test      # 176 个测试，Testcontainers 自动起真实的 MySQL 和 Redis
./mvnw verify    # 再加 JaCoCo 覆盖率报告（target/site/jacoco）：行 88.6%，分支 75.8%
```

端到端测试真的启动网关，对接一个可编程的假上游，覆盖：流式转发顺序、客户端断开时取消上游、截断的流不补 `[DONE]`、OpenAI ⇄ Claude 转换、限流滑动窗口（精确控制时间）、预扣与退款、用量日志与余额一致、进程被强杀和数据库长时间故障时用量记录不丢、重复写入不重复扣费、失败切换与熔断、缓存击穿时数据库只查一次、Redis 故障降级与恢复后对账、孤儿预扣回收、首个事件前的流式失败切换、上游连着不出字时的两段时限（用 ping 吊着也不行）、指标标签基数、调用链接上调用方的 trace 并把 `traceparent` 带给上游（切换上游时每次尝试各一段）。

**混沌测试**（[报告](docs/chaos.md)）：两台网关在压力下依次经历 Redis 断连、MySQL 挂住 150 秒、kill -9 其中一台，结束后核对"每个成功请求恰好一条账单、两本账一致、没有重复扣费"。它测出了三个丢账单或账不平的问题（最严重的一次 150 秒里丢了 10,003 条账单），修完后全部通过。修复过程中自己引入的一个吞吐回退也是它测出来的。

```bash
python3 chaos/run.py --scenario all
```

**计费故障注入**（[说明](docs/billing.md#故障注入实验)）：在计费状态机的每一步之间注入 kill -9、断电、磁盘写不进、数据库挂、Redis 结算失败，以及充值、余额重建、Redis 丢数据和结算的各种先后顺序，以及"结算后崩溃 + Redis 丢账户"的组合，共 29 个实验；另有一个完整 HTTP 链路的并发测试（并发请求 + 充值 + Redis 丢数据）。把关键改动去掉，对应的实验都会失败。

**CI**：`.github/workflows/ci.yml`，每次 push / PR 跑编译、全部测试（Testcontainers）、JaCoCo 覆盖率门槛（总行 85%、分支 70%、计费核心 87%，低于就失败；当前 89% / 77%），测试报告标注在 PR 上；再构建 Docker 镜像并真的跑起来（`ci/smoke-image.sh`）：健康检查 UP、非 root、流式和非流式请求都真的有正文、两条账单入库且没有待对账的、Redis 和 MySQL 余额都正好是预期的 999,990 微美元、`docker stop` 正常退出；最后跑跨项目端到端：行程规划项目的 AI 助手经这个网关调模型，主上游第一次 503，检查只有那一轮切到备用、工具只执行一次、每轮恰好一条计费记录（行程规划仓库是私有的，需要配 `TRAVEL_PLANNER_TOKEN`，没配就跳过）。

**多实例**（[报告](docs/cluster.md)）：三台网关在 Nginx 后面，验证限流不被突破、余额不被并发超扣、kill -9 一台后账单全部恢复、对账不重复、缓存变更在各实例 200ms 内生效、三台同时充值和结算（中途清空 Redis）两本账一致、Redis 故障时降级额度按实例数分。它测出了三个实例重复对账（一半的工作是重复的，改成 `SKIP LOCKED` 认领后降到 1%）、重建余额和写账单的死锁、Redis 清空后实例数被低估。

```bash
python3 cluster/run.py
```

## 目录

```
src/main/java/com/sean/llm_gateway/
├── api/          对外接口，请求处理流程
├── provider/     路由和协议适配器（OpenAI / Anthropic）
├── auth/         虚拟 key 与三级缓存
├── quota/        限流、计费、用量日志
├── resilience/   上游和 Redis 熔断器
├── sse/          SSE 解析
├── upstream/     上游 HTTP 客户端
├── metrics/      Prometheus 指标
└── admin/        管理接口
src/main/resources/scripts/   限流和结算的 Lua 脚本
mock/      模拟大模型（JDK 单文件，支持故障注入）
bench/     压测工具和脚本
chaos/     混沌测试（两台网关 + 故障注入）
cluster/   多实例实验（Nginx + 三台网关）
eval/      token 估算误差评测
docs/      压测报告、计费一致性、多实例、监控说明
```

## 设计取舍

- **虚拟线程而不是 WebFlux**：LLM 请求是长时间等待的 IO 密集型负载，虚拟线程用同步写法就能获得和响应式相当的并发能力，代码好写、好调试。注意 JDK 21 中 `synchronized` 内阻塞会 pin 住 carrier 线程，所以 key 缓存用了 Caffeine 的异步加载。
- **降级而不是简单的失败放行**：Redis 故障时，短时间按本地保守额度放行（可用性优先，钱照样记在数据库里），时间长了暂停计费请求（成本可控）；而鉴权在 Redis 和 MySQL 都不可用时直接拒绝（安全优先）。
- **最终一致**：数据库余额由用量日志批量同步；key 禁用在多实例间最晚 30 秒生效（Redis 不可用时）。
- **先记账，再扣钱**：请求结束时先把用量记录追加到本地预写日志（`redis_pending` 先记成 true），等 fsync 确认（组提交，并发的等待合并成一次 fsync，每个计费请求多约 0.1ms），再去 Redis 结算，结算完追加一行结果。反过来的话，Redis 扣完钱进程就死了，账单就没了。任意一步之间崩溃，记录要么没落盘（Redis 也没扣，预扣到期退回），要么带着待对账标记进数据库，由对账补齐；Redis 结算和对账共用一个按请求 ID 的标记，所以不会扣两次。标记和余额、预扣放在同一个 Redis hash 里，同生共死：之前标记是单独一个带过期时间的 key，"结算后进程崩溃 + 标记单独丢失"会重复扣费（测试复现过），现在标记丢了余额一定也丢了，从 MySQL 带新版本重建。日志写不进去就同步写数据库；数据库也写不进去就不扣钱，并暂停计费请求（[说明](docs/billing.md)）。
- **用量日志不丢、不重**：后台线程从检查点开始批量写库，写库成功后才推进检查点。重复投递（写库成功但检查点没存上就崩了）靠 `request_id` 去重、唯一索引兜底：至少一次投递加幂等。之前的"内存队列 → 重试 → 落盘"在数据库挂住时会丢数据，混沌测试复现后换成了现在的方案，过程见[报告](docs/chaos.md)。
- **Redis 恢复后的余额对账**：降级期间放行的请求照常写用量日志、扣数据库余额，但 Redis 里的旧余额还在（数据没丢），不会重新加载，于是偏高、可能透支。做法是让 Redis 结算不上的请求在用量日志里标成 `redis_pending`，后台在 Redis 恢复后逐条补进 Redis：有预扣记录就退补差额，没有就直接扣实际费用。每个请求一旦记进 Redis 余额（正常结算或对账）就留一个标记，所以重复对账、"脚本执行成功但网关超时以为失败"都不会重复扣。只按单个请求调整，不用数据库余额覆盖 Redis，因此对账时仍在进行的请求的预扣不受影响。Redis 丢了数据、从数据库重新加载余额时，加载值里已经扣了待对账的请求，加载的同时把它们标成已对账。
- **余额版本由 MySQL 分配**：充值会删掉 Redis 余额、从 MySQL 重建。重建前后的结算和入库有多种交错：在途请求的预扣扣在旧余额上（会被退两次，复现 1820 应为 1400）；结算扣在旧余额上、账单还在本地日志里没入库，重建的快照里就没有它（复现 1450 应为 1400）。现在重建时在同一个事务里锁住 key 行、版本加一；预扣、结算标记、账单行都记下版本，账单入库时版本落后就交给对账扣在新版本上（[说明](docs/billing.md#充值余额重建和结算之间的竞态)）。
- **已知不足**：预写日志在本机磁盘上，整台机器连盘丢失时，还没写库的记录（通常零点几秒）会丢，而 Redis 已经扣了这部分钱；实例永久下线时需要新实例挂载它的日志目录接着写（生产环境可换成 Kafka / RocketMQ）；流式响应中途断开不计入熔断统计；图片输入暂不支持转换为 Claude 格式。
