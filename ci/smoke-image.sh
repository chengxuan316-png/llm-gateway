#!/usr/bin/env bash
# 镜像启动验证：把刚构建的镜像真的跑起来，连上 MySQL、Redis 和 mock 上游，确认能用。
#
#   1. docker compose 起 MySQL 和 Redis，等到健康
#   2. 在宿主机上起 mock 上游（:9000）
#   3. 用 host 网络跑网关容器，等 /actuator/health 变成 UP（Flyway 迁移、Redis 握手、预写日志目录都在这一步暴露问题）
#   4. 冒烟：以非 root 用户运行；建一个计费 key；非流式和流式各发一个请求，按 mock 的固定输出逐字核对
#      （ci/check_response.py：完整正文、没有错误事件、[DONE] 只出现一次且在最后、finish_reason 是 stop）；
#      两条账单写进了 MySQL、类型和状态对得上、没有待对账的；两本账的余额都正好是预期值（不只是"相等"：两边都没扣钱也相等）
#   5. docker stop 能在宽限期内正常退出
#
# 用法：ci/smoke-image.sh <镜像名>      失败时打印网关容器日志
set -euo pipefail
cd "$(dirname "$0")/.."

IMAGE=${1:?usage: ci/smoke-image.sh <image>}
ADMIN=$(openssl rand -hex 32)
NAME=gateway-smoke
MOCK_PID=
# mock 每个请求固定输入 10 个 token、输出 MOCK_TOKENS 个；mock-gpt 单价 0.15 / 0.60 美元每百万 token
# 每个请求 0.15×10 + 0.60×5 = 4.5 微美元，向上取整 5；两个请求 10。初始余额 1 美元 = 1,000,000 微美元
MOCK_TOKENS=5
START_MICROS=1000000
EXPECTED_MICROS=$((START_MICROS - 2 * 5))

fail() {
  echo "SMOKE FAILED: $*" >&2
  echo "---- gateway logs ----" >&2
  docker logs "$NAME" 2>&1 | tail -80 >&2 || true
  exit 1
}
cleanup() {
  docker rm -f "$NAME" >/dev/null 2>&1 || true
  [ -n "$MOCK_PID" ] && kill "$MOCK_PID" 2>/dev/null || true
}
trap cleanup EXIT

echo "== MySQL and Redis"
sh init-env.sh
MYSQL_PASSWORD=$(sed -n "s/^MYSQL_PASSWORD=//p" .env)
export MYSQL_PASSWORD
test -n "$MYSQL_PASSWORD"
docker compose up -d --wait mysql redis

echo "== mock upstream"
java -Dport=9000 -Dttft=50 -Dinterval=10 -Dtokens=$MOCK_TOKENS mock/MockLlm.java > /tmp/smoke-mock.log 2>&1 &
MOCK_PID=$!
for _ in $(seq 1 30); do curl -s -o /dev/null localhost:9000 && break; sleep 1; done

echo "== gateway container"
docker run -d --name "$NAME" --network host \
  -e MYSQL_PASSWORD -e GATEWAY_ADMIN_TOKEN=$ADMIN -e GATEWAY_REQUIRE_SAFE_EVICTION=true \
  "$IMAGE" >/dev/null
STATUS=
for _ in $(seq 1 120); do
  STATUS=$(curl -s localhost:8080/actuator/health | sed -nE 's/.*"status":"([A-Z]+)".*/\1/p' || true)
  [ "$STATUS" = UP ] && break
  [ "$(docker inspect -f '{{.State.Running}}' "$NAME")" = true ] || fail "container exited"
  sleep 1
done
[ "$STATUS" = UP ] || fail "health is '$STATUS' after 120s"
echo "health UP"

echo "== smoke"
[ "$(docker exec "$NAME" id -u)" = 10001 ] || fail "container is running as root"

CREATED=$(curl -sf localhost:8080/admin/keys -H "X-Admin-Token: $ADMIN" -H 'Content-Type: application/json' \
  -d '{"name":"smoke","balanceUsd":1}') || fail "could not create a key"
KEY=$(echo "$CREATED" | sed -E 's/.*"key":"([^"]+)".*/\1/')
KEY_ID=$(echo "$CREATED" | sed -E 's/.*"id":([0-9]+).*/\1/')

curl -sf -o /tmp/smoke-normal.json localhost:8080/v1/chat/completions -H "Authorization: Bearer $KEY" \
  -H 'Content-Type: application/json' -d '{"model":"mock-gpt","messages":[{"role":"user","content":"hi"}]}' \
  || fail "non-streaming request failed"
python3 ci/check_response.py normal /tmp/smoke-normal.json $MOCK_TOKENS || fail "wrong non-streaming response"

# 流式：解析 SSE 逐字核对。只看"有正文、有 [DONE]"会放过只发了一个 token 就结束、或者正文之后来了 error 的流
curl -sfN -o /tmp/smoke-stream.txt localhost:8080/v1/chat/completions -H "Authorization: Bearer $KEY" \
  -H 'Content-Type: application/json' -d '{"model":"mock-gpt","stream":true,"messages":[{"role":"user","content":"hi"}]}' \
  || fail "streaming request failed"
python3 ci/check_response.py stream /tmp/smoke-stream.txt $MOCK_TOKENS || fail "wrong streaming response"

mysql_q() { docker compose exec -T mysql sh -c 'MYSQL_PWD="$MYSQL_PASSWORD" exec mysql -ugateway llm_gateway -N -B -e "$1"' sh "$1" 2>/dev/null; }
ROWS=
PENDING=
for _ in $(seq 1 30); do
  ROWS=$(mysql_q "SELECT COUNT(*) FROM usage_logs WHERE key_id = $KEY_ID")
  PENDING=$(mysql_q "SELECT COUNT(*) FROM usage_logs WHERE key_id = $KEY_ID AND redis_pending")
  [ "$ROWS" = 2 ] && [ "$PENDING" = 0 ] && break
  sleep 1
done
# 轮询可能是超时退出的：每个条件都要单独再判一次
[ "$ROWS" = 2 ] || fail "expected 2 usage rows, found '$ROWS'"
[ "$PENDING" = 0 ] || fail "$PENDING bills are still waiting for reconciliation"
# 每条账单：是否流式 / 状态码 / 结果 / 输入 token / 输出 token / 费用。先非流式、后流式
BILLS=$(mysql_q "SELECT GROUP_CONCAT(CONCAT(stream, '/', status, '/', outcome, '/', prompt_tokens, '/',
                 completion_tokens, '/', cost_micros) ORDER BY id) FROM usage_logs WHERE key_id = $KEY_ID")
[ "$BILLS" = "0/200/OK/10/$MOCK_TOKENS/5,1/200/OK/10/$MOCK_TOKENS/5" ] \
  || fail "unexpected bills (stream/status/outcome/prompt/completion/cost): $BILLS"
DB=$(mysql_q "SELECT balance_micros FROM api_keys WHERE id = $KEY_ID")
REDIS=$(docker compose exec -T redis redis-cli HGET "gw:{k$KEY_ID}:acct" b | tr -d '\r')
[ "$DB" = "$EXPECTED_MICROS" ] || fail "MySQL balance is $DB, expected $EXPECTED_MICROS"
[ "$REDIS" = "$EXPECTED_MICROS" ] || fail "Redis balance is '$REDIS', expected $EXPECTED_MICROS"
echo "2 bills ($BILLS), MySQL = Redis = $EXPECTED_MICROS micros"

echo "== graceful stop"
START=$(date +%s)
docker stop -t 30 "$NAME" >/dev/null
CODE=$(docker inspect -f '{{.State.ExitCode}}' "$NAME")
[ $(( $(date +%s) - START )) -lt 30 ] || fail "did not stop within 30s"
case "$CODE" in 0|143) ;; *) fail "exit code $CODE on stop" ;; esac
echo "stopped in $(( $(date +%s) - START ))s (exit $CODE)"

echo "SMOKE OK"
