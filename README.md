# LLM Gateway

[![CI](https://github.com/chengxuan316-png/llm-gateway/actions/workflows/ci.yml/badge.svg)](https://github.com/chengxuan316-png/llm-gateway/actions/workflows/ci.yml)

An OpenAI-compatible gateway for streaming chat and tool calls across OpenAI, DeepSeek and Anthropic. Applications use one virtual key. The gateway manages provider credentials, request limits, failover and usage accounting.

**Java 21 · Spring Boot 4 · Virtual threads · MySQL · Redis / Lua · Kafka · Caffeine · Resilience4j · OpenTelemetry**

[Quick start](#quick-start) · [Architecture](#architecture) · [Benchmarks](#benchmarks) · [Tests](#tests) · [Documentation](#documentation)

## Architecture

```mermaid
flowchart TD
    Client["Application or OpenAI SDK"] --> Auth["Verify virtual key"]
    Auth --> Admit["Check limits and reserve budget"]
    Admit <--> Redis[("Redis / Lua")]
    Admit --> Router["Select a healthy provider"]
    Router --> OpenAI["OpenAI / DeepSeek"]
    Router --> Claude["Anthropic adapter"]
    OpenAI --> Stream["Normalize response and usage"]
    Claude --> Stream
    Stream -->|JSON or SSE| Client
    Stream --> Journal["Local usage journal"]
    Journal -->|Settle reservation| Redis
    Journal -->|Batch writes| SQL[("MySQL ledger")]
    Journal -.-> Kafka["Optional Kafka topic"]
    Kafka --> SQL
```

The [Smart Travel Itinerary Planner](https://github.com/chengxuan316-png/smart-travel-itinerary-planner#readme) uses the gateway for request parsing, guide imports and assistant turns. One turn can make several model calls. Each call returns an `X-Request-Id` that maps to a usage record. A shared trace connects those calls to the planner's tools and solver.

### What happens during a request

1. **Authenticate and reserve.** The gateway hashes the virtual key with SHA-256 and looks it up in Caffeine, Redis and MySQL. A Redis Lua script checks request and token limits together with the available balance, then reserves capacity for the expected completion.
2. **Select an upstream.** Weighted routes, circuit breakers and concurrency limits isolate slow providers. A target with weight zero is available for failover. The Anthropic adapter translates messages, tool calls, tool results and streaming events in both directions.
3. **Commit to a stream.** A connection error, 429, 5xx or missing first useful event can trigger another attempt. Heartbeats do not count as output. Once text or a tool call reaches the client, the gateway keeps that provider for the rest of the stream. A stalled stream ends with partial usage charged once.
4. **Record and settle.** For billable requests, the default path waits for the local journal to flush to disk before settling the Redis reservation. A background writer inserts usage and updates the MySQL balance in one transaction. Request IDs make replay and reconciliation idempotent.

### Failure handling

| Failure | Behavior |
| --- | --- |
| Redis becomes unavailable | The default policy uses a bounded local quota and emergency budget, then pauses billable traffic during a prolonged outage. Pending charges are reconciled after recovery. |
| MySQL stops accepting writes | The journal retains pending records. The writer resumes from its checkpoint when the database returns. |
| The journal cannot persist a charge | The gateway tries a synchronous database write. If both paths fail, it pauses billable traffic. |
| An upstream stops sending data | The default first-event deadline is 60 seconds. After output begins, the idle timeout is 30 seconds. |
| A process exits during settlement | Recovery replays durable records, reconciles pending debits and releases expired reservations. |

**Durability boundary.** Each instance needs its own persistent `USAGE_JOURNAL_DIR`. Losing an instance and its disk can lose records that have not reached MySQL or Kafka. The local Kafka profile runs a single broker. See the [recovery report](docs/report-recovery.md) for the tested failure scenarios.

## Quick start

Use JDK 21, Docker Compose v2, `openssl`, `curl` and `jq`. The Maven wrapper is included. Run the commands from the repository root on a trusted development machine. The mock upstream requires no provider account.

**Terminal 1 — start MySQL, Redis and the mock provider**

```bash
sh init-env.sh
docker compose up -d --wait mysql redis
java mock/MockLlm.java
```

**Terminal 2 — start the gateway**

```bash
./mvnw spring-boot:run
```

**Terminal 3 — create a virtual key and stream a response**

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
  -d '{"model":"mock-claude","stream":true,"messages":[{"role":"user","content":"Hello"}]}'
```

Expect a sequence of `data:` events ending in `[DONE]`. This exercises the Anthropic adapter through the OpenAI endpoint. The creation response returns the plaintext key once. The sample balance is local test credit.

Open the [admin console](http://localhost:8080/console) with `GATEWAY_ADMIN_TOKEN` from your private `.env` to inspect usage. Stop both Java processes with Ctrl+C, then run `docker compose down`. The host process and Compose ports default to loopback. Keep this setup private.

## Configuration

[init-env.sh](init-env.sh) generates a private `.env` from [.env.example](.env.example) once. Compose and the host JVM read this file from the repository root. Environment variables take precedence. Keep the file private and use unquoted values. The MySQL and Grafana passwords initialize **new volumes only**. For an existing installation, back up the volumes and update the stored account passwords before switching configuration. Preserve the same journal directory across restarts.


The [application configuration](src/main/resources/application.yml) defines the initial aliases. Clients can list models with `GET /v1/models` and send streaming or non-streaming requests to `POST /v1/chat/completions`.

| Alias | Required environment | Purpose |
| --- | --- | --- |
| `mock-gpt`, `mock-claude` | Local mock on port 9000 | Exercise both protocol adapters |
| `mock-gpt-ha` | Local mocks on ports 9000 and 9001 | Test primary and backup routing |
| `deepseek-flash` | `DEEPSEEK_API_KEY` | DeepSeek |
| `claude-haiku` | `ANTHROPIC_API_KEY` | Anthropic |
| `gpt` | `OPENAI_API_KEY` and `OPENAI_MODEL` | OpenAI |

Set credentials in the gateway environment. Configure `input-price` and `output-price` in USD per million tokens for each billable route. Missing rates yield zero cost in the local ledger even when the provider charges for the call. Routes saved through the console override file settings.

| Optional feature | Setup |
| --- | --- |
| Failover demo | Replace the first mock with `java -Dfail-rate=0.5 mock/MockLlm.java`. Start `java -Dport=9001 mock/MockLlm.java` separately and call `mock-gpt-ha`. |
| Kafka delivery | Run `docker compose --profile kafka up -d kafka` and start the gateway with `GATEWAY_USAGE_SINK=kafka`. |
| Metrics and traces | Run `docker compose --profile monitoring up -d` and start the gateway with `TRACING_EXPORT=true`. Open [Grafana](http://localhost:3000) for Prometheus metrics and Tempo traces. |

## Benchmarks

At **800 concurrent streams**, the gateway served **73.8 requests/s** with virtual threads and **18.5 requests/s** with Tomcat's default pool of 200 platform threads. Both runs used the same Apple Silicon Mac and a local mock that streamed 100 tokens over roughly 10.8 seconds per request.

| Metric | 200 platform threads | Virtual threads |
| --- | ---: | ---: |
| Throughput | 18.5 req/s | 73.8 req/s |
| Median time to first token | 22.2 s | 563 ms |
| P99 time to first token | 32.9 s | 642 ms |
| Reported JVM thread count | 235 | 35 |

![Throughput and first-token latency by concurrency and thread model](docs/benchmark.png)

Queueing explains much of the difference. In a [separate two-vCPU experiment](docs/benchmark-threads.md), an 800-thread pool reached similar throughput when configured to allow traffic during Redis failures. It used more CPU and had higher tail latency. The results depend on the pool size, fallback policy and workload.

See the [benchmark report](docs/report-benchmark.md) for the 30-minute run, resource measurements and isolation experiments. The [original comparison](docs/benchmark.md) and [benchmark scripts](bench/) describe how to reproduce the runs.

## Tests

```bash
./mvnw test
./mvnw verify
```

Testcontainers starts disposable services for integration tests. `verify` includes the tests and generates a JaCoCo report at `target/site/jacoco/index.html`. [CI](.github/workflows/ci.yml) also [smoke-tests the Docker image](ci/smoke-image.sh). With `TRAVEL_PLANNER_TOKEN` configured, it runs the private planner against a failing primary and checks tool execution and billing across retries.

Use an isolated environment for [fault injection](chaos/run.py) and [multi-instance tests](cluster/run.py). These scenarios interrupt services and exercise recovery under load.

## Documentation

See [third-party notices](THIRD_PARTY.md) and the [runtime dependency inventory](DEPENDENCIES.md) before distribution. The detailed engineering reports are in Chinese.

| Topic | References |
| --- | --- |
| Request path | [Architecture](docs/architecture.md) · [Routing](docs/routing.md) · [Concurrency limits](docs/bulkhead.md) |
| Accounting | [Billing and replay](docs/billing.md) · [Token estimation](eval/token_estimate.py) · [Redis fallback](docs/degradation.md) |
| Operations | [Monitoring](docs/monitoring.md) · [Chaos tests](docs/chaos.md) · [Multi-instance recovery](docs/cluster.md) |
| Performance | [Experiment design](docs/benchmark-plan.md) · [Thread comparison](docs/benchmark-threads.md) · [Results](docs/report-benchmark.md) |
| Source | [Java application](src/main/java/com/sean/llm_gateway/) · [Lua scripts](src/main/resources/scripts/) · [Mock provider](mock/MockLlm.java) |
