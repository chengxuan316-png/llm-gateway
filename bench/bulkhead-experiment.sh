#!/usr/bin/env bash
# 舱壁对照实验：一个上游突然不响应，另一个上游正常，看正常上游的请求受不受影响。
#
#   mock :9000  正常：首 token 300ms，20 个 token，每个 50ms（一个请求约 1.3 秒）
#   mock :9001  不响应：首 token 要 120 秒（相当于挂住）
#   mock-gpt  → :9000        mock-slow → :9001
#
# 网关的连接数是有限的资源（Tomcat max-connections，生产里还有文件描述符、内存、上游连接池），这里限到 MAX_CONN。
# 先用 SLOW_C 个并发打 mock-slow 把它堆满，10 秒后再用 FAST_C 个并发打 mock-gpt，测正常请求的成功率和延迟。
# 两轮：舱壁关掉 / 打开（mock-slow 的上游最多 SLOW_LIMIT 个在途）。结果追加到 bench/bulkhead.csv。
#
# 用法：bench/bulkhead-experiment.sh       （先 docker compose up -d mysql redis）
# 参数：MAX_CONN=400 SLOW_C=500 SLOW_LIMIT=150 FAST_C=100 DURATION=30
set -euo pipefail
cd "$(dirname "$0")/.."

MAX_CONN=${MAX_CONN:-400}
SLOW_C=${SLOW_C:-500}
SLOW_LIMIT=${SLOW_LIMIT:-150}
FAST_C=${FAST_C:-100}
DURATION=${DURATION:-30}
ADMIN=$(openssl rand -hex 32)
RESULTS=bench/bulkhead.csv

for PORT in 8080 9000 9001; do
  if curl -s -o /dev/null --max-time 2 "localhost:$PORT"; then
    echo "ERROR: port $PORT is already in use" >&2; exit 1
  fi
done
[ -f "$RESULTS" ] || echo "bulkhead,max_connections,slow_concurrency,slow_limit,fast_concurrency,fast_ok,fast_failed,fast_rps,fast_ttft_p50_ms,fast_ttft_p95_ms,fast_ttft_p99_ms,fast_failures,slow_failures,bulkhead_rejected,gateway_threads,heap_mb" > "$RESULTS"

PIDS=()
cleanup() { [ ${#PIDS[@]} -gt 0 ] && kill "${PIDS[@]}" 2>/dev/null || true; }
trap cleanup EXIT

[ -f target/llm-gateway-0.0.1-SNAPSHOT.jar ] || ./mvnw -q -B package -DskipTests
java -Dport=9000 -Dttft=300 -Dinterval=50 -Dtokens=20 mock/MockLlm.java > /tmp/bulkhead-mock-fast.log 2>&1 &
PIDS+=($!)
java -Dport=9001 -Dttft=120000 -Dinterval=50 -Dtokens=20 mock/MockLlm.java > /tmp/bulkhead-mock-slow.log 2>&1 &
PIDS+=($!)
sleep 3

metric() { curl -s localhost:8080/actuator/prometheus | awk -v m="$1" '$1 ~ "^"m {sum+=$2} END {printf "%d", sum}'; }

for ENABLED in false true; do
  echo "== bulkhead enabled=$ENABLED"
  GATEWAY_ADMIN_TOKEN=$ADMIN java -Xmx1g -jar target/llm-gateway-0.0.1-SNAPSHOT.jar --server.port=8080 \
    --server.tomcat.max-connections="$MAX_CONN" --server.tomcat.accept-count=50 \
    --gateway.models.mock-slow.provider=mock-openai-backup --gateway.models.mock-slow.upstream-model=mock-llm \
    --gateway.bulkhead.enabled=$ENABLED --gateway.bulkhead.providers.mock-openai-backup="$SLOW_LIMIT" \
    --gateway.quota.usage-journal-dir="$(mktemp -d)" --logging.level.com.sean=ERROR > /tmp/bulkhead-gateway.log 2>&1 &
  GW=$!
  PIDS+=($GW)
  for _ in $(seq 1 90); do curl -sf -o /dev/null localhost:8080/actuator/health && break; sleep 1; done
  KEY_SLOW=$(curl -sf localhost:8080/admin/keys -H "X-Admin-Token: $ADMIN" -H 'Content-Type: application/json' \
    -d '{"name":"slow-tenant"}' | sed -E 's/.*"key":"([^"]+)".*/\1/')
  KEY_FAST=$(curl -sf localhost:8080/admin/keys -H "X-Admin-Token: $ADMIN" -H 'Content-Type: application/json' \
    -d '{"name":"fast-tenant"}' | sed -E 's/.*"key":"([^"]+)".*/\1/')

  # 打不响应的上游：比快请求多跑 15 秒，保证整个测量期间都堆满
  java -Dkey="$KEY_SLOW" -Dmodel=mock-slow -Dconcurrency="$SLOW_C" -Dduration=$((DURATION + 15)) -Dwarmup=0 \
    -Dlabel=slow bench/LoadTest.java > /tmp/bulkhead-slow.log 2>&1 &
  SLOW_PID=$!
  sleep 10
  java -Dkey="$KEY_FAST" -Dmodel=mock-gpt -Dconcurrency="$FAST_C" -Dduration="$DURATION" -Dwarmup=0 \
    -Dlabel=fast bench/LoadTest.java > /tmp/bulkhead-fast.log 2>&1 &
  FAST_PID=$!
  sleep $((DURATION / 2))
  THREADS=$(metric jvm_threads_live_threads)
  HEAP=$(curl -s localhost:8080/actuator/prometheus | grep '^jvm_memory_used_bytes' | grep 'area="heap"' | awk '{s+=$NF} END {printf "%d", s/1048576}')
  wait $FAST_PID || true
  REJECTED=$(metric gateway_bulkhead_rejected_total)
  kill $GW; wait $GW 2>/dev/null || true   # 网关一停，挂着的慢请求全部断开，慢的压测随之结束
  wait $SLOW_PID || true
  grep -v '^RESULT' /tmp/bulkhead-fast.log | grep -v 'Picked up' || true
  IFS=, read -r _ _ _ OK FAILED RPS T50 T99 _ _ _ T95 _ FAILS < <(grep '^RESULT' /tmp/bulkhead-fast.log)
  SLOW_FAILS=$(grep '^RESULT' /tmp/bulkhead-slow.log | awk -F, '{print $NF}')
  echo "$ENABLED,$MAX_CONN,$SLOW_C,$SLOW_LIMIT,$FAST_C,$OK,$FAILED,$RPS,$T50,$T95,$T99,$FAILS,$SLOW_FAILS,$REJECTED,$THREADS,$HEAP" | tee -a "$RESULTS"
  sleep 3
done
echo "results appended to $RESULTS"
