#!/usr/bin/env bash
# 性能对照实验：一次跑一组配置，在 LEVELS 里的每个并发下压测，结果追加到 bench/matrix.csv。
# 全部实验的组合见 bench/run-all-experiments.sh，实验设计和怎么读结果见 docs/benchmark-plan.md。
#
# 场景和 run-benchmark.sh 一样：mock 首 token 500ms，之后每 100ms 一个 token，共 100 个，一个请求约 10.8 秒。
#
# 配置（环境变量）：
#   MODE=virtual|platform    虚拟线程 / 平台线程
#   THREADS=200              平台线程模式下 Tomcat 的最大线程数（200、800、1200）
#   INSTANCES=1|3            1：直连网关 :8080；3：三个实例 8081-8083，压测打 Nginx :8088（先 docker compose --profile cluster up -d nginx）
#   REDIS=up|down            down：压测期间 docker pause Redis（数据还在，连不上），量降级放行的代价
#   METERED=0|1              1：用计费的 key，每个请求都走"记账 → 落盘 → 结算"完整计费路径
#   JOURNAL=group-commit|async|per-record   计费记录的刷盘策略（METERED=1 时才有区别）
#                            group-commit：结算前等 fsync（默认）；async：不等，后台每 10ms 刷；per-record：每条自己 fsync
#   LEVELS="400 800"         并发数
#   DURATION=30 WARMUP=5     每个并发的压测时长和预热（秒）
#   SAMPLE=0                 大于 0 时每隔这么多秒采一次网关的内存、线程、连接、积压，写到 bench/soak-<LABEL>.csv（长时间运行用）
#   LABEL=...                这组配置的名字，写进结果
set -euo pipefail
cd "$(dirname "$0")/.."

MODE=${MODE:-virtual}
THREADS=${THREADS:-200}
INSTANCES=${INSTANCES:-1}
REDIS=${REDIS:-up}
METERED=${METERED:-0}
JOURNAL=${JOURNAL:-group-commit}
LEVELS=${LEVELS:-"400 800"}
DURATION=${DURATION:-30}
WARMUP=${WARMUP:-5}
SAMPLE=${SAMPLE:-0}
LABEL=${LABEL:-"$MODE-t$THREADS-i$INSTANCES-redis_$REDIS-m$METERED-$JOURNAL"}
ADMIN=$(openssl rand -hex 32)
RESULTS=bench/matrix.csv
REDIS_CONTAINER=llm-gateway-redis-1

case "$MODE" in virtual) VIRTUAL=true ;; platform) VIRTUAL=false ;; *) echo "MODE must be virtual or platform" >&2; exit 1 ;; esac
case "$JOURNAL" in
  group-commit) JOURNAL_ARGS=() ;;
  async) JOURNAL_ARGS=(--gateway.quota.usage-sync-before-settle=false) ;;
  per-record) JOURNAL_ARGS=(--gateway.quota.usage-journal-fsync-interval=0) ;;
  *) echo "JOURNAL must be group-commit, async or per-record" >&2; exit 1 ;;
esac
if [ "$INSTANCES" = 3 ]; then
  PORTS=(8081 8082 8083); URL=http://localhost:8088/v1/chat/completions
  curl -s -o /dev/null --max-time 2 localhost:8088 || { echo "ERROR: start Nginx first: docker compose --profile cluster up -d nginx" >&2; exit 1; }
else
  PORTS=(8080); URL=http://localhost:8080/v1/chat/completions
fi

for PORT in "${PORTS[@]}" 9000; do
  if curl -s -o /dev/null --max-time 2 "localhost:$PORT"; then
    echo "ERROR: port $PORT is already in use. Stop the running gateway/mock first (lsof -i :$PORT)." >&2
    exit 1
  fi
done

[ -f "$RESULTS" ] || echo "label,mode,threads,instances,redis,metered,journal,concurrency,ok,failed,rps,ttft_p50_ms,ttft_p99_ms,total_p50_ms,total_p99_ms,ttft_p90_ms,jvm_threads,heap_mb,degraded_admits" > "$RESULTS"

PIDS=()
cleanup() {
  docker unpause "$REDIS_CONTAINER" >/dev/null 2>&1 || true
  [ ${#PIDS[@]} -gt 0 ] && kill "${PIDS[@]}" 2>/dev/null || true
}
trap cleanup EXIT

echo "building..."
./mvnw -q -B package -DskipTests

java -Dttft=500 -Dinterval=100 -Dtokens=100 mock/MockLlm.java > /tmp/bench-mock.log 2>&1 &
PIDS+=($!)

# 只改这组实验要比较的开关，其余配置完全一样
JOURNAL_ROOT=$(mktemp -d)
for PORT in "${PORTS[@]}"; do
  GATEWAY_ADMIN_TOKEN=$ADMIN java -Xmx1g -jar target/llm-gateway-0.0.1-SNAPSHOT.jar --server.port="$PORT" \
    --spring.threads.virtual.enabled=$VIRTUAL --server.tomcat.threads.max="$THREADS" \
    --gateway.quota.usage-journal-dir="$JOURNAL_ROOT/$PORT" ${JOURNAL_ARGS[@]+"${JOURNAL_ARGS[@]}"} \
    --logging.level.com.sean=WARN > "/tmp/bench-gateway-$PORT.log" 2>&1 &
  PIDS+=($!)
  # 一个一个启动：同时起几个 JVM 会把 CPU 占满，Redis 握手超时，实例起不来
  for _ in $(seq 1 90); do curl -sf -o /dev/null "localhost:$PORT/actuator/health" && break; sleep 1; done
  curl -sf -o /dev/null "localhost:$PORT/actuator/health" || { echo "ERROR: gateway :$PORT failed to start, see /tmp/bench-gateway-$PORT.log" >&2; exit 1; }
done

BODY='{"name":"benchmark"}'
[ "$METERED" = 1 ] && BODY='{"name":"benchmark-metered","balanceUsd":100000}'
KEY=$(curl -sf "localhost:${PORTS[0]}/admin/keys" -H "X-Admin-Token: $ADMIN" -H 'Content-Type: application/json' \
  -d "$BODY" | sed -E 's/.*"key":"([^"]+)".*/\1/') || { echo "ERROR: could not create an API key" >&2; exit 1; }

# 所有实例上某个指标的和
metric() {
  local total=0
  for PORT in "${PORTS[@]}"; do
    total=$(( total + $(curl -s "localhost:$PORT/actuator/prometheus" | awk -v m="$1" '$1 ~ "^"m {sum+=$2} END {printf "%d", sum}') ))
  done
  echo "$total"
}

# 堆内存（MB）：jvm_memory_used_bytes 里 area="heap" 的几项之和
heap_mb() {
  local total=0
  for PORT in "${PORTS[@]}"; do
    total=$(( total + $(curl -s "localhost:$PORT/actuator/prometheus" | grep '^jvm_memory_used_bytes' | grep 'area="heap"' \
      | awk '{sum+=$NF} END {printf "%d", sum / 1048576}') ))
  done
  echo "$total"
}

SAMPLER_PID=
if [ "$SAMPLE" -gt 0 ]; then
  SOAK=bench/soak-$LABEL.csv
  echo "seconds,heap_used_mb,jvm_threads,hikari_active,open_files,inflight,journal_lag_bytes,redis_pending_rows" > "$SOAK"
  (
    START=$(date +%s)
    while true; do
      sleep "$SAMPLE"
      PENDING=$(docker exec llm-gateway-mysql-1 sh -c 'MYSQL_PWD="$MYSQL_PASSWORD" exec mysql -ugateway llm_gateway -N -B "$@"' sh \
        -e "SELECT COUNT(*) FROM usage_logs WHERE redis_pending" 2>/dev/null || echo -1)
      echo "$(( $(date +%s) - START )),$(heap_mb),$(metric jvm_threads_live_threads),$(metric hikaricp_connections_active),$(metric process_files_open_files),$(metric gateway_inflight_requests),$(metric gateway_usage_journal_lag_bytes),$PENDING" >> "$SOAK"
    done
  ) &
  SAMPLER_PID=$!
  PIDS+=($SAMPLER_PID)
fi

for C in $LEVELS; do
  echo "== $LABEL, concurrency $C"
  DEGRADED_BEFORE=$(metric gateway_quota_admit_degraded_total)
  [ "$REDIS" = down ] && docker pause "$REDIS_CONTAINER" >/dev/null
  java -Dkey="$KEY" -Durl="$URL" -Dconcurrency="$C" -Dduration="$DURATION" -Dwarmup="$WARMUP" -Dlabel="$LABEL" \
    bench/LoadTest.java > /tmp/bench-run.log 2>&1 &
  LT_PID=$!
  sleep $((WARMUP + DURATION / 2))
  THREADS_NOW=$(metric jvm_threads_live_threads)
  HEAP=$(heap_mb)
  wait $LT_PID
  [ "$REDIS" = down ] && docker unpause "$REDIS_CONTAINER" >/dev/null
  DEGRADED=$(( $(metric gateway_quota_admit_degraded_total) - DEGRADED_BEFORE ))
  grep -v '^RESULT' /tmp/bench-run.log | grep -v 'Picked up' || true
  echo "gateway threads=$THREADS_NOW heap=${HEAP}MB degraded admissions=$DEGRADED"
  # RESULT,label,concurrency,ok,failed,rps,ttft50,ttft99,total50,total99,ttft90
  IFS=, read -r _ _ CONC OK FAILED RPS T50 T99 TOT50 TOT99 T90 _ < <(grep '^RESULT' /tmp/bench-run.log)
  echo "$LABEL,$MODE,$THREADS,$INSTANCES,$REDIS,$METERED,$JOURNAL,$CONC,$OK,$FAILED,$RPS,$T50,$T99,$TOT50,$TOT99,$T90,$THREADS_NOW,$HEAP,$DEGRADED" >> "$RESULTS"
done
echo "results appended to $RESULTS"
