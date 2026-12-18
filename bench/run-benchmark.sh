#!/usr/bin/env bash
# 压测：同一份代码，分别用虚拟线程和平台线程（Tomcat 默认 200 个线程）跑，在不同并发下对比。
#
# 场景：模拟大模型的长流式响应。mock 首 token 500ms，之后每 100ms 一个 token，共 100 个，
#       一个请求大约持续 10 秒，期间网关的处理线程绝大部分时间都在等上游。
#
# 用法（先 docker compose up -d）：
#   bench/run-benchmark.sh virtual        只跑虚拟线程
#   bench/run-benchmark.sh platform       只跑平台线程
#   LEVELS="100 200 400" DURATION=30 bench/run-benchmark.sh virtual
# 结果追加到 bench/results.csv
set -euo pipefail
cd "$(dirname "$0")/.."

MODE=${1:?usage: bench/run-benchmark.sh virtual|platform}
LEVELS=${LEVELS:-"100 200 400 800"}
DURATION=${DURATION:-30}
WARMUP=${WARMUP:-5}
ADMIN=$(openssl rand -hex 32)
RESULTS=bench/results.csv

case "$MODE" in
  virtual) VIRTUAL=true ;;
  platform) VIRTUAL=false ;;
  *) echo "mode must be virtual or platform"; exit 1 ;;
esac

# 端口被占用时，新网关起不来，脚本却会连到旧进程上测出错误的数据。先检查，有问题直接报错退出
for PORT in 8080 9000; do
  if curl -s -o /dev/null --max-time 2 "localhost:$PORT"; then
    echo "ERROR: port $PORT is already in use. Stop the running gateway/mock first (lsof -i :$PORT)." >&2
    exit 1
  fi
done

[ -f "$RESULTS" ] || echo "mode,concurrency,ok,failed,rps,ttft_p50_ms,ttft_p99_ms,total_p50_ms,total_p99_ms,ttft_p90_ms,jvm_threads,tomcat_busy_threads,inflight" > "$RESULTS"

cleanup() { kill "${GW_PID:-}" "${MOCK_PID:-}" 2>/dev/null || true; }
trap cleanup EXIT

echo "building..."
./mvnw -q -B package -DskipTests

java -Dttft=500 -Dinterval=100 -Dtokens=100 mock/MockLlm.java > /tmp/bench-mock.log 2>&1 &
MOCK_PID=$!

# 只切换一个开关：spring.threads.virtual.enabled。其余配置完全一样
GATEWAY_ADMIN_TOKEN=$ADMIN java -Xmx1g -jar target/llm-gateway-0.0.1-SNAPSHOT.jar \
  --spring.threads.virtual.enabled=$VIRTUAL --logging.level.com.sean=WARN > /tmp/bench-gateway-$MODE.log 2>&1 &
GW_PID=$!
for _ in $(seq 1 60); do curl -sf -o /dev/null localhost:8080/actuator/health && break; sleep 1; done
if ! kill -0 "$GW_PID" 2>/dev/null; then
  echo "ERROR: gateway failed to start, see /tmp/bench-gateway-$MODE.log" >&2
  exit 1
fi

# 不限流、不计费的 key，压的是网关本身
KEY=$(curl -sf localhost:8080/admin/keys -H "X-Admin-Token: $ADMIN" -H 'Content-Type: application/json' \
  -d '{"name":"benchmark"}' | sed -E 's/.*"key":"([^"]+)".*/\1/') || {
  echo "ERROR: could not create an API key on the gateway" >&2
  exit 1
}

metric() { curl -s localhost:8080/actuator/prometheus | awk -v m="$1" '$1 ~ "^"m {sum+=$2} END {printf "%d", sum}'; }

for C in $LEVELS; do
  echo "== $MODE, concurrency $C"
  java -Dkey="$KEY" -Dconcurrency="$C" -Dduration="$DURATION" -Dwarmup="$WARMUP" -Dlabel="$MODE" \
    bench/LoadTest.java > /tmp/bench-run.log 2>&1 &
  LT_PID=$!
  # 压测进行到一半时采样：网关此刻有多少个 JVM 线程、Tomcat 有多少线程在忙、有多少请求在处理
  sleep $((WARMUP + DURATION / 2))
  THREADS=$(metric jvm_threads_live_threads)
  BUSY=$(metric tomcat_threads_busy_threads)
  INFLIGHT=$(metric gateway_inflight_requests)
  wait $LT_PID
  grep -v '^RESULT' /tmp/bench-run.log | grep -v 'Picked up'
  echo "gateway threads=$THREADS tomcat_busy=$BUSY inflight=$INFLIGHT"
  LINE=$(grep '^RESULT' /tmp/bench-run.log | cut -d, -f2-)
  echo "$LINE,$THREADS,$BUSY,$INFLIGHT" >> "$RESULTS"
done
