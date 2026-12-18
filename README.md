# 大模型网关（LLM Gateway）

[![持续集成](https://github.com/chengxuan316-png/llm-gateway/actions/workflows/ci.yml/badge.svg)](https://github.com/chengxuan316-png/llm-gateway/actions/workflows/ci.yml)

应用只需一把虚拟密钥，就能通过兼容 OpenAI 的接口调用 OpenAI、DeepSeek 和 Anthropic 的模型。网关统一管理厂商密钥、限流、路由、故障切换和用量结算，支持流式对话与工具调用。

**Java 21 · Spring Boot 4 · 虚拟线程 · MySQL · Redis / Lua · Kafka · Caffeine · Resilience4j · OpenTelemetry**

[快速开始](#快速开始) · [系统架构](#系统架构) · [配置说明](#配置说明) · [性能压测](#性能压测) · [测试与验证](#测试与验证) · [相关文档](#相关文档)

## 系统架构

```mermaid
flowchart TD
    Client["业务应用或 OpenAI SDK"] --> Auth["校验虚拟密钥"]
    Auth --> Admit["检查限额并预扣费用"]
    Admit <--> Redis[("Redis / Lua")]
    Admit --> Router["选择可用上游"]
    Router --> OpenAI["OpenAI / DeepSeek"]
    Router --> Claude["Anthropic 协议适配器"]
    OpenAI --> Stream["统一响应格式和用量口径"]
    Claude --> Stream
    Stream -->|JSON 或 SSE| Client
    Stream --> Journal["本地用量日志"]
    Journal -->|按实际用量结算| Redis
    Journal -->|批量写入| SQL[("MySQL 账本")]
    Journal -.-> Kafka["可选的 Kafka 消息队列"]
    Kafka --> SQL
```

[智能旅行计划](https://github.com/chengxuan316-png/smart-travel-itinerary-planner#readme)通过网关解析旅行需求、导入攻略并驱动行程助手。用户发出一条消息，助手可能多次调用模型。每次调用返回的 `X-Request-Id` 都能关联到一条用量记录。同一条调用链还可以查看工具执行、路线求解和上游重试分别用了多久。

### 一次请求如何完成

1. **鉴权与预扣**。网关对虚拟密钥计算 SHA-256 摘要，依次查询 Caffeine、Redis 和 MySQL。Redis Lua 脚本在一次原子操作中检查请求次数、Token 限额和余额，并按预计用量预留额度。
2. **路由与隔离**。网关按权重选择上游，通过熔断器和并发上限隔离响应慢的服务。权重为零的目标只在故障切换时启用。Anthropic 适配器负责双向转换消息、工具调用、工具结果和流式事件。
3. **流式转发**。首段正文或工具调用发给客户端之前，连接失败、HTTP 429、5xx 或首个有效事件超时都可以触发切换。心跳不算有效输出。开始向客户端输出后，网关不再切换上游，以免重复生成内容。中途停滞时，网关结束响应，按已输出部分结算一次。
4. **记账与对账**。默认配置下，计费请求先等待本地日志刷盘，再结算 Redis 中的预扣。后台任务在同一个 MySQL 事务中写入用量并更新余额。重放和对账都按请求 ID 去重。

### 故障处理

| 故障 | 系统行为 |
| --- | --- |
| Redis 不可用 | 默认先按本地限额和应急预算放行。故障持续时暂停计费请求，恢复后补做对账。 |
| MySQL 无法写入 | 保留尚未入库的日志，数据库恢复后从检查点继续写入。 |
| 本地日志无法落盘 | 尝试同步写入数据库。如果两条路径都失败，暂停计费请求。 |
| 上游停止输出 | 默认等待首个有效事件最多 60 秒。开始输出后，连续 30 秒无新内容就结束该流。 |
| 进程在结算中退出 | 重启后重放已落盘记录、核对待扣款项并释放过期预扣。 |

每个实例都需要独立且持久化的 `USAGE_JOURNAL_DIR`。如果整机和磁盘同时丢失，尚未写入 MySQL 或 Kafka 的记录可能丢失。本地 Kafka 配置只启动一个节点。已验证的故障场景见[恢复实验报告](docs/report-recovery.md)。

## 快速开始

准备 JDK 21、Docker Compose v2、`openssl`、`curl` 和 `jq`。仓库已附带 Maven Wrapper。下面三个终端都从仓库根目录开始，使用本地模拟上游，无需厂商账号。

### 在终端一启动数据库、缓存和模拟上游

```bash
sh init-env.sh
docker compose up -d --wait mysql redis
java mock/MockLlm.java
```

### 在终端二启动网关

```bash
./mvnw spring-boot:run
```

### 在终端三创建虚拟密钥并发起流式对话

```bash
curl -fsS http://localhost:8080/actuator/health

ADMIN=$(sed -n 's/^GATEWAY_ADMIN_TOKEN=//p' .env)
KEY=$(curl -fsS http://localhost:8080/admin/keys \
  -H "X-Admin-Token: $ADMIN" \
  -H 'Content-Type: application/json' \
  -d '{"name":"demo","rpmLimit":60,"balanceUsd":5}' | jq -er '.key')

curl -fsSN http://localhost:8080/v1/chat/completions \
  -H "Authorization: Bearer $KEY" \
  -H 'Content-Type: application/json' \
  -d '{"model":"mock-claude","stream":true,"messages":[{"role":"user","content":"你好"}]}'
```

终端会依次收到多条 `data:` 事件，最后一条以 `[DONE]` 结束。这次请求使用 OpenAI 接口，经过 Anthropic 适配器转发。网关只在创建时返回一次明文密钥，示例中的 5 美元是本地测试额度。

使用 `.env` 中的 `GATEWAY_ADMIN_TOKEN` 登录[管理控制台](http://localhost:8080/console)查看用量。结束演示时，在前两个终端分别按 Ctrl+C，再执行 `docker compose down`。宿主机上的网关和 Compose 端口默认只监听本机回环地址。

## 配置说明

[初始化脚本](init-env.sh)首次运行时根据[环境变量示例](.env.example)生成私有 `.env`，再次执行会保留已有文件。Compose 和宿主机上的 Java 进程都从仓库根目录读取该文件，系统环境变量优先。请使用不带引号的值，并妥善保管文件。

**MySQL 和 Grafana 的初始密码仅对新数据卷生效。** 已有部署应先备份数据卷，再修改服务中保存的账户密码并同步配置。重启时应继续使用原有的用量日志目录。

[应用配置](src/main/resources/application.yml)定义初始模型别名。客户端可通过 `GET /v1/models` 查看模型列表，通过 `POST /v1/chat/completions` 发起流式或非流式对话。

| 模型别名 | 所需配置 | 用途 |
| --- | --- | --- |
| `mock-gpt`、`mock-claude` | 在 9000 端口运行模拟服务 | 验证两种协议适配器 |
| `mock-gpt-ha` | 在 9000 和 9001 端口分别运行模拟服务 | 验证主备切换 |
| `deepseek-flash` | `DEEPSEEK_API_KEY` | 接入 DeepSeek |
| `claude-haiku` | `ANTHROPIC_API_KEY` | 接入 Anthropic |
| `gpt` | `OPENAI_API_KEY` 和 `OPENAI_MODEL` | 接入 OpenAI |

厂商密钥只需配置在网关侧。每条计费路由的 `input-price` 和 `output-price` 分别表示每百万输入、输出 Token 的美元价格。未填单价时，本地账本会显示零费用，厂商仍可能收费。控制台保存的路由优先于文件配置。

| 可选功能 | 启用方法 |
| --- | --- |
| 故障切换演示 | 用 `java -Dfail-rate=0.5 mock/MockLlm.java` 替换第一个模拟服务，再单独运行 `java -Dport=9001 mock/MockLlm.java`，调用 `mock-gpt-ha`。 |
| 通过 Kafka 写入账单 | 执行 `docker compose --profile kafka up -d kafka`，启动网关时设置 `GATEWAY_USAGE_SINK=kafka`。 |
| 指标与链路追踪 | 执行 `docker compose --profile monitoring up -d`，启动网关时设置 `TRACING_EXPORT=true`。在 [Grafana](http://localhost:3000) 查看 Prometheus 指标和 Tempo 调用链。 |

## 性能压测

在同一台搭载 Apple Silicon 的 Mac 上，模拟上游每次请求输出 100 个 Token，持续约 10.8 秒。**800 个并发流式请求下，虚拟线程的吞吐量为每秒 73.8 次，Tomcat 默认 200 个平台线程的吞吐量为每秒 18.5 次。**

| 指标 | 200 个平台线程 | 虚拟线程 |
| --- | ---: | ---: |
| 每秒完成请求数 | 18.5 | 73.8 |
| 首个 Token 延迟中位数 | 22.2 秒 | 563 毫秒 |
| 首个 Token 延迟 P99 | 32.9 秒 | 642 毫秒 |
| JVM 报告的线程数 | 235 | 35 |

![不同并发量下两种线程模型的吞吐量、首个 Token 延迟和 JVM 线程数](docs/benchmark.png)

平台线程池达到上限后，请求排队是延迟上升的主要原因。在[另一组双核虚拟机实验](docs/benchmark-threads.md)中，将平台线程池增至 800，并允许 Redis 故障时继续放行，也能达到相近吞吐量，但 CPU 消耗和尾延迟更高。解读数据时需要同时考虑线程池大小、降级策略和负载特征。

[完整压测报告](docs/report-benchmark.md)包含 30 分钟持续压测、资源占用和并发隔离实验。复现方法见[原始对照实验](docs/benchmark.md)和[压测脚本](bench/)。

## 测试与验证

```bash
./mvnw test
./mvnw verify
```

Testcontainers 为集成测试启动临时服务。`verify` 包含测试，并在 `target/site/jacoco/index.html` 生成 JaCoCo 覆盖率报告。[持续集成流程](.github/workflows/ci.yml)还会[启动并验证 Docker 镜像](ci/smoke-image.sh)。配置 `TRAVEL_PLANNER_TOKEN` 后，跨项目测试会模拟主上游故障，检查切换时是否重复执行工具或重复计费。

[故障注入](chaos/run.py)和[多实例实验](cluster/run.py)会主动中断服务，以验证负载下的恢复能力。请在隔离环境中运行。

## 相关文档

| 主题 | 资料 |
| --- | --- |
| 请求处理 | [架构设计](docs/architecture.md) · [模型路由](docs/routing.md) · [并发隔离](docs/bulkhead.md) |
| 计费与对账 | [计费与日志重放](docs/billing.md) · [Token 估算](eval/token_estimate.py) · [Redis 降级](docs/degradation.md) |
| 运维与恢复 | [监控与追踪](docs/monitoring.md) · [混沌测试](docs/chaos.md) · [多实例恢复](docs/cluster.md) |
| 性能 | [实验设计](docs/benchmark-plan.md) · [线程模型对比](docs/benchmark-threads.md) · [压测结果](docs/report-benchmark.md) |
| 源码 | [Java 应用](src/main/java/com/sean/llm_gateway/) · [Lua 脚本](src/main/resources/scripts/) · [模拟上游](mock/MockLlm.java) |
| 发布准备 | [第三方材料与许可](THIRD_PARTY.md) · [运行时依赖清单](DEPENDENCIES.md) |
