#!/usr/bin/env bash
# 虚拟线程 / 平台线程 / 资源占用对照实验（A–G），结果追加到 bench/threads-matrix.csv。
#
#   组  并发   线程模型
#   A   100    平台线程 200
#   B   800    平台线程 200
#   C   800    平台线程 800
#   D   800    虚拟线程
#   E   1500   平台线程 1500
#   F   1500   虚拟线程
#   G   3000   虚拟线程
#
# 场景：mock 首 token 500ms，之后每 100ms 一个 token，共 100 个，一个流式请求约 10.8 秒（和 run-benchmark.sh 一样）。
# 每组单独起一个网关进程（JVM 参数完全一样，只改线程模型），预热 WARMUP 秒后测 DURATION 秒，期间每 2 秒采一次资源。
# 舱壁的上限调到很大：这里比的是线程模型，不让舱壁（默认全局 2000）把 G 组挡掉。
#
# 采集：
#   TTFT P50/P95/P99、总耗时 P95、吞吐、错误率（LoadTest）
#   CPU：进程 CPU 占用（process_cpu_usage，0–1 是占整台机器的比例）的平均和峰值
#   堆：jvm_memory_used_bytes{area=heap} 的峰值；RSS：/proc/<pid>/status 的 VmRSS 峰值（进程实际占的物理内存）
#   GC：测量期间 jvm_gc_pause_seconds 的累计停顿、次数，以及单次最长停顿
#   OS 线程数：/proc/<pid>/status 的 Threads 峰值（虚拟线程不算，载体线程算）；JVM 平台线程数 jvm_threads_live_threads
#   文件描述符：/proc/<pid>/fd 的个数峰值（每个连接一个：客户端一个、上游一个）
#   降级：放行数（gateway_quota_admit_degraded_total）和降级限流拒绝 / 暂停数（gateway_quota_degraded_total 里 allowed 以外的）。
#         Redis 本身是好的，这两个不为 0 说明网关进程抢不到 CPU，Redis 命令超过了 200ms 超时（见 docs/benchmark-threads.md）
#   EXTRA_ARGS="--gateway.degradation.mode=FAIL_OPEN" SUFFIX=-open：额外的网关参数和组名后缀（排除降级限流，只看线程模型）
#
# 用法：bench/threads-matrix.sh            全部
#       SETS="D F G" bench/threads-matrix.sh
#       SOAK=1800 SETS=F bench/threads-matrix.sh   长时间运行：F 组跑 30 分钟，每 30 秒采样写 bench/soak-F.csv
# 准备：docker compose up -d mysql redis
set -euo pipefail
cd "$(dirname "$0")/.."

SETS=${SETS:-"A B C D E F G"}
DURATION=${DURATION:-40}
WARMUP=${WARMUP:-10}
SOAK=${SOAK:-0}
METERED=${METERED:-0}
ADMIN=$(openssl rand -hex 32)
RESULTS=bench/threads-matrix.csv
MACHINE=${MACHINE:-"$(nproc)vcpu-$(uname -s)"}

config() {
  case "$1" in
    A) echo "100 platform 200" ;;
    B) echo "800 platform 200" ;;
    C) echo "800 platform 800" ;;
    D) echo "800 virtual -" ;;
    E) echo "1500 platform 1500" ;;
    F) echo "1500 virtual -" ;;
    G) echo "3000 virtual -" ;;
    *) echo "unknown group $1" >&2; exit 1 ;;
  esac
}

for PORT in 8080 9000 9091; do
  if curl -s -o /dev/null --max-time 2 "localhost:$PORT"; then
    echo "ERROR: port $PORT is already in use" >&2; exit 1
  fi
done
[ -f "$RESULTS" ] || echo "machine,group,concurrency,mode,tomcat_threads,ok,failed,error_rate,rps,ttft_p50_ms,ttft_p95_ms,ttft_p99_ms,total_p95_ms,cpu_avg,cpu_max,heap_max_mb,rss_max_mb,gc_pause_ms,gc_count,gc_max_ms,os_threads_max,jvm_threads_max,fds_max,degraded_allowed,degraded_rejected,failures" > "$RESULTS"

PIDS=()
cleanup() { [ ${#PIDS[@]} -gt 0 ] && kill "${PIDS[@]}" 2>/dev/null || true; }
trap cleanup EXIT

[ -f target/llm-gateway-0.0.1-SNAPSHOT.jar ] || ./mvnw -q -B package -DskipTests
java -Dttft=500 -Dinterval=100 -Dtokens=100 mock/MockLlm.java > /tmp/tm-mock.log 2>&1 &
PIDS+=($!)
sleep 3

# 指标走单独的管理端口（自己的 Tomcat 连接器和线程）：平台线程 200 个全被 10 秒的流占住时，
# 和业务共用端口的 /actuator 请求也要排队，5 秒都拿不到（第一次跑 B 组就是这样失败的）
prom() { curl -s --max-time 5 localhost:9091/actuator/prometheus || true; }
# 指标求和（同名带不同标签的几行加起来）
sum_metric() { awk -v m="$1" '$1 ~ "^"m"({|$)" {s+=$NF} END {printf "%.6f", s}'; }
max_metric() { awk -v m="$1" '$1 ~ "^"m"({|$)" {if ($NF>x) x=$NF} END {printf "%.6f", x}'; }

for G in $SETS; do
  read -r C MODE THREADS < <(config "$G")
  VIRTUAL=$([ "$MODE" = virtual ] && echo true || echo false)
  TOMCAT_ARGS=()
  [ "$THREADS" != - ] && TOMCAT_ARGS=(--server.tomcat.threads.max="$THREADS")
  echo "== $G: concurrency $C, $MODE ${THREADS/-/}"
  GATEWAY_ADMIN_TOKEN=$ADMIN java -Xmx1g -jar target/llm-gateway-0.0.1-SNAPSHOT.jar --server.port=8080 \
    --management.server.port=9091 --spring.threads.virtual.enabled=$VIRTUAL ${TOMCAT_ARGS[@]+"${TOMCAT_ARGS[@]}"} \
    --gateway.bulkhead.global=100000 --gateway.bulkhead.per-key=100000 --gateway.bulkhead.per-provider=100000 \
    --gateway.quota.usage-journal-dir="$(mktemp -d)" --logging.level.com.sean=WARN ${EXTRA_ARGS:-} > "/tmp/tm-gateway-$G.log" 2>&1 &
  GW=$!
  PIDS+=($GW)
  for _ in $(seq 1 90); do curl -sf -o /dev/null localhost:9091/actuator/health && break; sleep 1; done
  curl -sf -o /dev/null localhost:9091/actuator/health || { echo "ERROR: gateway failed to start (/tmp/tm-gateway-$G.log)" >&2; exit 1; }
  BODY='{"name":"threads-matrix"}'
  [ "$METERED" = 1 ] && BODY='{"name":"threads-matrix","balanceUsd":100000}'
  KEY=$(curl -sf localhost:8080/admin/keys -H "X-Admin-Token: $ADMIN" -H 'Content-Type: application/json' \
    -d "$BODY" | sed -E 's/.*"key":"([^"]+)".*/\1/')

  RUN_FOR=$DURATION
  [ "$SOAK" -gt 0 ] && RUN_FOR=$SOAK
  java -Dkey="$KEY" -Dconcurrency="$C" -Dduration="$RUN_FOR" -Dwarmup="$WARMUP" -Dlabel="$G" \
    bench/LoadTest.java > "/tmp/tm-load-$G.log" 2>&1 &
  LT=$!
  sleep "$WARMUP"

  # 测量窗口开始：记下 GC 和降级的起点，之后每 2 秒（长时间运行每 30 秒）采一次
  P=$(prom)
  GC_SUM0=$(echo "$P" | sum_metric jvm_gc_pause_seconds_sum); GC_CNT0=$(echo "$P" | sum_metric jvm_gc_pause_seconds_count)
  DEG0=$(echo "$P" | sum_metric gateway_quota_admit_degraded_total)
  DREJ0=$(echo "$P" | awk '/^gateway_quota_degraded_total/ && !/decision="allowed"/ {s+=$NF} END {printf "%d", s}')
  INTERVAL=2
  SOAK_FILE=
  if [ "$SOAK" -gt 0 ]; then
    INTERVAL=30; SOAK_FILE=bench/soak-$G.csv
    echo "seconds,cpu,heap_mb,rss_mb,os_threads,fds,gc_pause_total_ms,inflight,journal_lag_bytes" > "$SOAK_FILE"
  fi
  SAMPLES=/tmp/tm-samples-$G
  : > "$SAMPLES"
  START=$(date +%s)
  while kill -0 $LT 2>/dev/null; do
    P=$(prom) || true
    CPU=$(echo "$P" | sum_metric process_cpu_usage)
    HEAP=$(echo "$P" | awk '/^jvm_memory_used_bytes/ && /area="heap"/ {s+=$NF} END {printf "%d", s/1048576}')
    JT=$(echo "$P" | sum_metric jvm_threads_live_threads)
    RSS=$(awk '/VmRSS/ {printf "%d", $2/1024}' /proc/$GW/status 2>/dev/null || echo 0)
    OST=$(awk '/^Threads/ {print $2}' /proc/$GW/status 2>/dev/null || echo 0)
    FDS=$(ls /proc/$GW/fd 2>/dev/null | wc -l)
    echo "$CPU $HEAP $RSS $OST $FDS $JT" >> "$SAMPLES"
    if [ -n "$SOAK_FILE" ]; then
      echo "$(( $(date +%s) - START )),$CPU,$HEAP,$RSS,$OST,$FDS,$(echo "$P" | sum_metric jvm_gc_pause_seconds_sum | awk '{printf "%d", $1*1000}'),$(echo "$P" | sum_metric gateway_inflight_requests | awk '{printf "%d", $1}'),$(echo "$P" | sum_metric gateway_usage_journal_lag_bytes | awk '{printf "%d", $1}')" >> "$SOAK_FILE"
    fi
    sleep $INTERVAL
  done
  wait $LT || true
  P=$(prom)
  GC_MS=$(awk -v a="$GC_SUM0" -v b="$(echo "$P" | sum_metric jvm_gc_pause_seconds_sum)" 'BEGIN {printf "%d", (b-a)*1000}')
  GC_CNT=$(awk -v a="$GC_CNT0" -v b="$(echo "$P" | sum_metric jvm_gc_pause_seconds_count)" 'BEGIN {printf "%d", b-a}')
  GC_MAX=$(echo "$P" | max_metric jvm_gc_pause_seconds_max | awk '{printf "%d", $1*1000}')
  DEG=$(awk -v a="$DEG0" -v b="$(echo "$P" | sum_metric gateway_quota_admit_degraded_total)" 'BEGIN {printf "%d", b-a}')
  DREJ=$(( $(echo "$P" | awk '/^gateway_quota_degraded_total/ && !/decision="allowed"/ {s+=$NF} END {printf "%d", s}') - DREJ0 ))
  read -r CPU_AVG CPU_MAX HEAP_MAX RSS_MAX OST_MAX FDS_MAX JT_MAX < <(awk '
    {c+=$1; n++; if ($1>cm) cm=$1; if ($2>h) h=$2; if ($3>r) r=$3; if ($4>t) t=$4; if ($5>f) f=$5; if ($6>j) j=$6}
    END {printf "%.2f %.2f %d %d %d %d %d\n", c/n, cm, h, r, t, f, j}' "$SAMPLES")
  kill $GW; wait $GW 2>/dev/null || true

  grep -v '^RESULT' "/tmp/tm-load-$G.log" | grep -v 'Picked up' || true
  IFS=, read -r _ _ _ OK FAILED RPS T50 T99 _ _ _ T95 TOT95 FAILS < <(grep '^RESULT' "/tmp/tm-load-$G.log")
  ERR=$(awk -v ok="$OK" -v f="$FAILED" 'BEGIN {printf "%.4f", (ok+f) ? f/(ok+f) : 0}')
  echo "$MACHINE,$G${SUFFIX:-},$C,$MODE,$THREADS,$OK,$FAILED,$ERR,$RPS,$T50,$T95,$T99,$TOT95,$CPU_AVG,$CPU_MAX,$HEAP_MAX,$RSS_MAX,$GC_MS,$GC_CNT,$GC_MAX,$OST_MAX,$JT_MAX,$FDS_MAX,$DEG,$DREJ,$FAILS" | tee -a "$RESULTS"
  sleep 3
done
echo "results appended to $RESULTS"
