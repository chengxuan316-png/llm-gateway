#!/usr/bin/env bash
# 性能对照实验的全部组合（docs/benchmark-plan.md 里每一组实验的目的和怎么读结果）。
# 全部跑完约 2.5 小时，其中长时间运行 30 分钟。可以只跑某几组：bench/run-all-experiments.sh threads soak
#
# 准备：docker compose up -d mysql redis；第 4 组还要 docker compose --profile cluster up -d nginx
# 机器：压测工具、mock、网关在同一台机器上会互相抢 CPU。数字只在同一台机器的组之间可比；
#       要报绝对值，压测工具和 mock 最好放在另一台机器上（改 LoadTest 的 -Durl 和网关的 MOCK_BASE_URL）
set -euo pipefail
cd "$(dirname "$0")/.."
GROUPS_TO_RUN=${*:-"threads knee redis instances journal soak"}

for GROUP in $GROUPS_TO_RUN; do
  case "$GROUP" in
    threads)   # 1. 平台线程只是线程不够吗？把 Tomcat 线程加到 800、1200 再比
      for T in 200 800 1200; do
        MODE=platform THREADS=$T LEVELS="400 800 1200" LABEL=platform-$T bench/run-matrix.sh
      done
      MODE=virtual LEVELS="400 800 1200" LABEL=virtual bench/run-matrix.sh ;;
    knee)      # 2. 虚拟线程在多大并发开始变差（拐点）
      MODE=virtual LEVELS="400 800 1600 2400 3200 4000" LABEL=virtual-knee bench/run-matrix.sh ;;
    redis)     # 3. Redis 连不上时降级放行的代价（计费 key，走完整的计费路径）
      MODE=virtual METERED=1 REDIS=up LEVELS="400 800" LABEL=redis-up bench/run-matrix.sh
      MODE=virtual METERED=1 REDIS=down LEVELS="400 800" LABEL=redis-down bench/run-matrix.sh ;;
    instances) # 4. 单实例和三实例：横向扩展能不能线性
      MODE=virtual INSTANCES=1 METERED=1 LEVELS="800 1600 2400" LABEL=one-instance bench/run-matrix.sh
      MODE=virtual INSTANCES=3 METERED=1 LEVELS="800 1600 2400" LABEL=three-instances bench/run-matrix.sh ;;
    journal)   # 6. 计费记录刷盘策略：可靠性和吞吐的取舍
      for J in async group-commit per-record; do
        MODE=virtual METERED=1 JOURNAL=$J LEVELS="400 800 1600" LABEL=journal-$J bench/run-matrix.sh
      done ;;
    soak)      # 5. 持续 30 分钟：内存、线程、连接、积压有没有慢慢涨
      MODE=virtual METERED=1 LEVELS="800" DURATION=1800 SAMPLE=30 LABEL=soak-30m bench/run-matrix.sh ;;
    *) echo "unknown group $GROUP (threads knee redis instances journal soak)" >&2; exit 1 ;;
  esac
done
echo "all done: bench/matrix.csv, bench/soak-*.csv"
