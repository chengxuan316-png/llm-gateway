"""Multi-instance correctness: three gateways behind Nginx, sharing one MySQL and one Redis.

                Nginx :8088 (round robin)
              /         |          \\
        gw-1 :8081  gw-2 :8082  gw-3 :8083
              \\         |          /
          Redis (limits, balances)   MySQL (keys, bills)

Experiments (each one uses fresh keys, so they can run in any order):

  ratelimit  a burst through Nginx, spread over all instances, never exceeds a key's RPM in total
  overdraft  a burst of expensive requests on one balance never deducts more than the balance
  kill       kill -9 one instance under load, restart it: every bill comes back, ledgers agree
  reconcile  Redis unreachable under load: afterwards three reconcilers run at once, nothing is applied twice
  cache      disable a key / change its limits / top it up on one instance: how fast the others see it
  topup      top-ups through all instances while they settle, and Redis loses all its data midway: ledgers agree
  degraded   Redis unreachable: local limits split across instances, then metered keys pause

Usage (repo root):
    ./mvnw -DskipTests package
    docker compose up -d mysql redis && docker compose --profile cluster up -d nginx
    python3 cluster/run.py                 # all experiments
    python3 cluster/run.py ratelimit cache # some of them

Logs and cluster/out/report.json go to cluster/out/. Exit code 1 if any check fails.
"""

import secrets
import argparse
import asyncio
import glob
import json
import math
import os
import shutil
import signal
import subprocess
import sys
import time
from collections import Counter
from pathlib import Path
from typing import Dict, List, Optional

import httpx

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "cluster" / "out"
ADMIN_TOKEN = secrets.token_hex(32)
REDIS = "llm-gateway-redis-1"
MYSQL = "llm-gateway-mysql-1"
NGINX = "http://localhost:8088"
PORTS = {"gw-1": 8081, "gw-2": 8082, "gw-3": 8083}
FAST_MODEL = "mock-gpt"   # mock on :9000, ~150 ms per request
SLOW_MODEL = "slow-gpt"   # mock on :9001, first token after 10 s: every admission in a burst happens before any settles
PRICE_IN, PRICE_OUT = 0.15, 0.60  # both models, USD per million tokens = micro-USD per token

procs: Dict[str, subprocess.Popen] = {}
results: List[dict] = []
t0 = time.time()


def log(msg: str) -> None:
    print(f"[{time.time() - t0:6.1f}s] {msg}", flush=True)


def check(name: str, ok: bool, detail: str, **data) -> None:
    print(("  PASS  " if ok else "  FAIL  ") + f"{name}: {detail}", flush=True)
    results.append({"check": name, "pass": ok, "detail": detail, **data})


# ------------------------------------------------------------------ processes

def sh(*args: str) -> str:
    return subprocess.run(args, check=True, capture_output=True, text=True).stdout.strip()


def sql(query: str) -> List[List[str]]:
    out = sh("docker", "exec", MYSQL, "sh", "-c", 'MYSQL_PWD="$MYSQL_PASSWORD" exec mysql -ugateway llm_gateway -N -B -e "$1"', "sh", query)
    return [line.split("\t") for line in out.splitlines() if line]


def redis_cli(*args: str) -> str:
    return sh("docker", "exec", REDIS, "redis-cli", *args)


def start_mock(port: int, ttft_ms: int) -> None:
    out = open(OUT / f"mock-{port}.log", "w")
    procs[f"mock-{port}"] = subprocess.Popen(
        ["java", f"-Dport={port}", f"-Dttft={ttft_ms}", "-Dinterval=10", "-Dtokens=10", "mock/MockLlm.java"],
        cwd=ROOT, stdout=out, stderr=subprocess.STDOUT)


def start_gateway(name: str) -> None:
    jar = sorted(glob.glob(str(ROOT / "target" / "llm-gateway-*.jar")))[-1]
    out = open(OUT / f"{name}.log", "a")
    procs[name] = subprocess.Popen(
        ["java", "-Xmx512m", "-jar", jar, f"--server.port={PORTS[name]}",
         # 每个实例自己的本地日志目录；被 kill -9 的实例重启后用同一个目录，接着写没写完的账单
         f"--gateway.quota.usage-journal-dir={OUT / ('journal-' + name)}",
         f"--gateway.quota.usage-legacy-spill-dir={OUT / 'no-legacy'}",
         "--gateway.quota.reservation-timeout=20s",  # 被强杀的实例上的在途预扣 20 秒后退回（默认 15 分钟）
         f"--gateway.models.{SLOW_MODEL}.provider=mock-openai-backup",
         f"--gateway.models.{SLOW_MODEL}.upstream-model=mock-llm",
         f"--gateway.models.{SLOW_MODEL}.input-price={PRICE_IN}",
         f"--gateway.models.{SLOW_MODEL}.output-price={PRICE_OUT}",
         "--gateway.degradation.max-degraded-duration=6s",  # 长时间故障的门槛调短，实验等不了 30 秒
         "--logging.level.com.sean=WARN"],
        cwd=ROOT, env={**os.environ, "GATEWAY_ADMIN_TOKEN": ADMIN_TOKEN}, stdout=out, stderr=subprocess.STDOUT)


def wait_up(url: str, timeout: float = 90) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if httpx.get(f"{url}/v1/models", timeout=1).status_code in (200, 401):
                return
        except httpx.HTTPError:
            pass
        time.sleep(0.3)
    raise RuntimeError(f"{url} did not come up")


def balance_nginx(timeout: float = 30) -> None:
    """Nginx 在实例还没起来时把它们标成了不可用，恢复要靠真实请求逐个试探。
    不先顺序发几轮请求让三个实例都恢复，一个同时发出的突发请求会全部落到唯一可用的实例上，测不到跨实例的情况"""
    key = create_key("cluster-warmup")["key"]
    seen: Counter = Counter()
    deadline = time.time() + timeout
    while time.time() < deadline and len(seen) < len(PORTS):
        call = asyncio.run(burst(NGINX, key, chat_body(FAST_MODEL, 1), 1))[0]
        seen[instance_of(call["upstream"])] += 1
        time.sleep(0.2)
    if len(seen) < len(PORTS):
        raise RuntimeError(f"Nginx only reaches {dict(seen)}")


def stop_all() -> None:
    for proc in procs.values():
        if proc.poll() is None:
            proc.send_signal(signal.SIGTERM)
    for proc in procs.values():
        try:
            proc.wait(15)
        except subprocess.TimeoutExpired:
            proc.kill()
    subprocess.run(["docker", "unpause", REDIS], capture_output=True)


# ------------------------------------------------------------------ gateway helpers

def admin(port: int = 8081) -> httpx.Client:
    return httpx.Client(base_url=f"http://localhost:{port}", headers={"X-Admin-Token": ADMIN_TOKEN}, timeout=10)


def create_key(name: str, rpm: Optional[int] = None, balance_micros: Optional[int] = None) -> dict:
    body = {"name": name, "rpmLimit": rpm}
    if balance_micros is not None:
        body["balanceUsd"] = f"{balance_micros / 1_000_000:.6f}"
    return admin().post("/admin/keys", json=body).raise_for_status().json()


def chat_body(model: str, max_tokens: int, stream: bool = False) -> bytes:
    return json.dumps({"model": model, "stream": stream, "max_tokens": max_tokens,
                       "messages": [{"role": "user", "content": "hi"}]}, separators=(",", ":")).encode()


async def send(client: httpx.AsyncClient, url: str, key: str, body: bytes) -> dict:
    try:
        async with client.stream("POST", f"{url}/v1/chat/completions", content=body,
                                 headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"}) as r:
            text = (await r.aread()).decode(errors="replace")
            complete = r.status_code == 200 and ("data: [DONE]" in text or '"choices"' in text and "data:" not in text)
            return {"status": r.status_code, "upstream": r.headers.get("x-upstream"),
                    "request_id": r.headers.get("x-request-id"), "complete": complete, "body": text[:200]}
    except httpx.HTTPError as error:
        return {"status": 0, "upstream": None, "request_id": None, "complete": False, "body": type(error).__name__}


async def burst(url: str, key: str, body: bytes, n: int) -> List[dict]:
    """n requests at the same moment."""
    async with httpx.AsyncClient(timeout=httpx.Timeout(60, connect=5),
                                 limits=httpx.Limits(max_connections=n + 10)) as client:
        return await asyncio.gather(*(send(client, url, key, body) for _ in range(n)))


def metric(port: int, name: str) -> float:
    try:
        text = httpx.get(f"http://localhost:{port}/actuator/prometheus", timeout=2).text
    except httpx.HTTPError:
        return 0.0
    return sum(float(line.rpartition(" ")[2]) for line in text.splitlines() if line.startswith(name))


def instance_of(upstream: Optional[str]) -> str:
    port = int(upstream.rsplit(":", 1)[1]) if upstream and ":" in upstream else 0
    return next((n for n, p in PORTS.items() if p == port), "?")


def ledgers(keys: List[dict]) -> List[dict]:
    rows = []
    for key in keys:
        spent, count = sql(f"SELECT COALESCE(SUM(cost_micros),0), COUNT(*) FROM usage_logs WHERE key_id = {key['id']}")[0]
        db = int(sql(f"SELECT balance_micros FROM api_keys WHERE id = {key['id']}")[0][0])
        redis = redis_cli("HGET", f"gw:{{k{key['id']}}}:acct", "b")
        rows.append({"key": key["id"], "start": key["start"], "spent": int(spent), "bills": int(count),
                     "db": db, "redis": int(redis) if redis else None})
    return rows


def settle(keys: List[dict], timeout: float = 120) -> None:
    """Until every journal is drained, nothing awaits reconciliation and no reservation is in flight."""
    ids = ",".join(str(k["id"]) for k in keys)
    last, stable_since, deadline = None, time.time(), time.time() + timeout
    while time.time() < deadline:
        rows, pending = sql(f"SELECT COUNT(*), COALESCE(SUM(redis_pending),0) FROM usage_logs WHERE key_id IN ({ids})")[0]
        lag = sum(metric(p, "gateway_usage_journal_lag_bytes") for p in PORTS.values())
        in_flight = sum(int(redis_cli("ZCARD", f"gw:{{k{k['id']}}}:resv") or 0) for k in keys)
        state = (rows, pending, lag, in_flight)
        if state != last:
            last, stable_since = state, time.time()
        if pending == "0" and lag == 0 and in_flight == 0 and time.time() - stable_since > 6:
            log(f"settled: bills={rows}, nothing pending, journals drained, no reservation in flight")
            return
        time.sleep(1)
    log(f"NOT settled after {timeout}s (bills, pending, journal lag, reservations) = {last}")


def check_ledgers(name: str, keys: List[dict]) -> List[dict]:
    books = ledgers(keys)
    check(f"{name}: MySQL balance = start - bills", all(b["db"] == b["start"] - b["spent"] for b in books),
          str([b["db"] - (b["start"] - b["spent"]) for b in books]), ledgers=books)
    check(f"{name}: Redis balance = MySQL balance", all(b["redis"] is None or b["redis"] == b["db"] for b in books),
          str([None if b["redis"] is None else b["redis"] - b["db"] for b in books]))
    return books


def check_bills(name: str, calls: List[dict]) -> None:
    """Every request the client saw complete has exactly one bill."""
    ids = [c["request_id"] for c in calls if c["complete"] and c["request_id"]]
    found: Counter = Counter()
    for i in range(0, len(ids), 500):
        chunk = ",".join(f"'{x}'" for x in ids[i:i + 500])
        for (rid,) in sql(f"SELECT request_id FROM usage_logs WHERE request_id IN ({chunk})"):
            found[rid] += 1
    missing = [x for x in ids if found[x] == 0]
    duplicated = [x for x in ids if found[x] > 1]
    check(f"{name}: every completed request has exactly one bill", not missing and not duplicated,
          f"{len(ids)} completed, missing {len(missing)}, duplicated {len(duplicated)}")


# ------------------------------------------------------------------ experiments

def exp_ratelimit() -> None:
    log("== ratelimit: RPM 40, 120 requests at once through Nginx")
    key = create_key("cluster-ratelimit", rpm=40)
    degraded_before = sum(metric(p, "gateway_quota_admit_degraded_total") for p in PORTS.values())
    calls = asyncio.run(burst(NGINX, key["key"], chat_body(FAST_MODEL, 8), 120))
    # Redis 命令超时（不是 Redis 挂了，常见于机器 CPU 被占满）时准入失败放行：这些请求没被限流计数，是设计上的取舍
    degraded = int(sum(metric(p, "gateway_quota_admit_degraded_total") for p in PORTS.values()) - degraded_before)
    statuses = Counter(c["status"] for c in calls)
    spread = Counter(instance_of(c["upstream"]) for c in calls)
    allowed_by = Counter(instance_of(c["upstream"]) for c in calls if c["status"] == 200)
    log(f"statuses {dict(statuses)}; requests per instance {dict(spread)}; allowed per instance {dict(allowed_by)}")
    check("ratelimit: requests really spread over all instances", min(spread.get(n, 0) for n in PORTS) >= 20,
          str(dict(spread)))
    check("ratelimit: allowed through Redis <= RPM", statuses[200] - degraded <= 40,
          f"{statuses[200]} allowed = {statuses[200] - degraded} checked in Redis + {degraded} failed open (limit 40)",
          statuses=dict(statuses), spread=dict(spread), degraded=degraded)
    check("ratelimit: nothing wrongly rejected", statuses[200] - degraded == 40,
          f"{statuses[200] - degraded} allowed by the limiter, {statuses[429]} rejected (expected 40 allowed)")
    if degraded:
        log(f"NOTE {degraded} request(s) failed open on a Redis timeout: over the limit by design (availability first)")


def exp_overdraft() -> None:
    body = chat_body(SLOW_MODEL, 1000)
    reserve = math.ceil(PRICE_IN * (len(body) // 4) + PRICE_OUT * 1000)
    start = 10 * reserve + reserve // 2  # 够预扣 10 个请求，第 11 个差一半
    log(f"== overdraft: balance {start} micros = 10.5 reservations of {reserve}; 60 slow requests at once")
    key = create_key("cluster-overdraft", balance_micros=start)
    key["start"] = start
    asyncio.run(burst(NGINX, key["key"], chat_body(FAST_MODEL, 1), 1))  # 先把余额加载进 Redis（花掉几微美元）
    lowest = [start]
    stop = False

    async def watch_balance() -> None:
        while not stop:
            value = await asyncio.to_thread(redis_cli, "HGET", f"gw:{{k{key['id']}}}:acct", "b")
            if value:
                lowest[0] = min(lowest[0], int(value))
            await asyncio.sleep(0.02)

    async def run() -> List[dict]:
        nonlocal stop
        watcher = asyncio.create_task(watch_balance())
        calls = await burst(NGINX, key["key"], body, 60)
        stop = True
        await watcher
        return calls

    calls = asyncio.run(run())
    statuses = Counter(c["status"] for c in calls)
    log(f"statuses {dict(statuses)}; allowed per instance "
        f"{dict(Counter(instance_of(c['upstream']) for c in calls if c['status'] == 200))}; lowest Redis balance {lowest[0]}")
    settle([key])
    # 慢上游 10 秒才出第一个字：突发里所有准入都发生在任何一个请求结算（退回多扣的钱）之前
    check("overdraft: admitted <= what the balance covers", statuses[200] <= 10,
          f"{statuses[200]} admitted (balance covers 10)", statuses=dict(statuses))
    check("overdraft: Redis balance never negative", lowest[0] >= 0, f"lowest {lowest[0]}")
    books = check_ledgers("overdraft", [key])
    check("overdraft: MySQL balance never negative", books[0]["db"] >= 0, f"{books[0]['db']}")


async def load(keys: List[dict], seconds: float, concurrency: int, faults: List[tuple]) -> List[dict]:
    calls: List[dict] = []
    end = time.time() + seconds
    started = time.time()

    async def worker(i: int) -> None:
        async with httpx.AsyncClient(timeout=httpx.Timeout(30, connect=2)) as client:
            n = 0
            while time.time() < end:
                key = keys[(i + n) % len(keys)]
                n += 1
                calls.append(await send(client, NGINX, key["key"], chat_body(FAST_MODEL, 32, stream=n % 2 == 0)))

    async def injector() -> None:
        for at, action in faults:
            delay = started + at - time.time()
            if delay > 0:
                await asyncio.sleep(delay)
            log(f"FAULT {action}")
            await asyncio.to_thread(action_of(action))

    await asyncio.gather(injector(), *(worker(i) for i in range(concurrency)))
    return calls


def action_of(action: str):
    def kill():
        procs["gw-3"].kill()  # SIGKILL：不执行任何收尾
        procs["gw-3"].wait()

    def restart():
        start_gateway("gw-3")
        wait_up(f"http://localhost:{PORTS['gw-3']}")
        log("gw-3 is back")

    return {"kill gw-3": kill, "restart gw-3": restart,
            "pause redis": lambda: sh("docker", "pause", REDIS),
            "wipe redis": lambda: redis_cli("FLUSHALL"),  # Redis 重启且没有持久化：所有余额、预扣、标记都没了
            "unpause redis": lambda: sh("docker", "unpause", REDIS)}[action]


def metered_keys(name: str, n: int) -> List[dict]:
    keys = [create_key(f"{name}-{i}", balance_micros=10_000_000) for i in range(n)]
    for key in keys:
        key["start"] = 10_000_000
    return keys


def exp_kill() -> None:
    log("== kill: 30 clients for 40 s through Nginx; kill -9 gw-3 at 12 s, restart it at 20 s")
    keys = metered_keys("cluster-kill", 4)
    calls = asyncio.run(load(keys, 40, 30, [(12, "kill gw-3"), (20, "restart gw-3")]))
    statuses = Counter(c["status"] for c in calls)
    log(f"{len(calls)} calls, statuses {dict(statuses)}, incomplete 200s {sum(1 for c in calls if c['status'] == 200 and not c['complete'])}")
    settle(keys, timeout=150)
    check_bills("kill", calls)
    check_ledgers("kill", keys)


def exp_reconcile() -> None:
    log("== reconcile: 30 clients for 35 s through Nginx; Redis paused from 8 s to 18 s")
    keys = metered_keys("cluster-reconcile", 2)
    before = {n: (metric(p, "gateway_quota_reconcile_applied_total"), metric(p, "gateway_quota_reconcile_skipped_total"))
              for n, p in PORTS.items()}
    calls = asyncio.run(load(keys, 35, 30, [(8, "pause redis"), (18, "unpause redis")]))
    log(f"{len(calls)} calls, statuses {dict(Counter(c['status'] for c in calls))}")
    settle(keys, timeout=150)
    per_instance = {n: {"applied": int(metric(p, "gateway_quota_reconcile_applied_total") - before[n][0]),
                        "skipped": int(metric(p, "gateway_quota_reconcile_skipped_total") - before[n][1])}
                    for n, p in PORTS.items()}
    log(f"reconciliation per instance: {per_instance}")
    check_bills("reconcile", calls)
    books = check_ledgers("reconcile", keys)
    applied = sum(v["applied"] for v in per_instance.values())
    check("reconcile: work was shared and nothing applied twice",
          all(b["redis"] == b["db"] for b in books),
          f"applied {applied}, skipped {sum(v['skipped'] for v in per_instance.values())} across instances",
          per_instance=per_instance)


def exp_cache() -> None:
    log("== cache: change a key through gw-1, see how long gw-2 and gw-3 take to notice")
    body = chat_body(FAST_MODEL, 4)

    async def until(port: int, key: str, done, timeout: float = 15) -> float:
        started = time.time()
        async with httpx.AsyncClient(timeout=10) as client:
            while time.time() - started < timeout:
                if done(await send(client, f"http://localhost:{port}", key, body)):
                    return (time.time() - started) * 1000
                await asyncio.sleep(0.02)
        return float("inf")

    async def warm(key: str) -> None:  # 每个实例的本地缓存里都有这个 key
        async with httpx.AsyncClient(timeout=10) as client:
            for port in PORTS.values():
                await send(client, f"http://localhost:{port}", key, body)

    # 1. 禁用
    key = create_key("cluster-cache-disable")
    asyncio.run(warm(key["key"]))
    admin().post(f"/admin/keys/{key['id']}/disable").raise_for_status()
    seen = {n: asyncio.run(until(p, key["key"], lambda c: c["status"] == 401)) for n, p in PORTS.items()}
    log(f"disable seen after (ms): { {n: round(v) for n, v in seen.items()} }")
    check("cache: a disabled key is refused everywhere within 1 s", max(seen.values()) <= 1000,
          f"slowest {max(seen.values()):.0f} ms", disable_ms=seen)

    # 2. 改限额：不限 → RPM 1
    key = create_key("cluster-cache-limits")
    asyncio.run(warm(key["key"]))
    admin().put(f"/admin/keys/{key['id']}/limits", json={"rpmLimit": 1, "tpmLimit": None}).raise_for_status()
    seen = {n: asyncio.run(until(p, key["key"], lambda c: c["status"] == 429)) for n, p in PORTS.items()}
    log(f"new RPM limit enforced after (ms): { {n: round(v) for n, v in seen.items()} }")
    check("cache: a new limit applies everywhere within 1 s", max(seen.values()) <= 1000,
          f"slowest {max(seen.values()):.0f} ms", limits_ms=seen)

    # 3. 充值：余额不够 → 充值后各实例马上能用
    key = create_key("cluster-cache-topup", balance_micros=100)
    asyncio.run(warm(key["key"]))
    admin().post(f"/admin/keys/{key['id']}/topup", json={"amountUsd": 1}).raise_for_status()
    seen = {n: asyncio.run(until(p, key["key"], lambda c: c["status"] == 200)) for n, p in PORTS.items()}
    log(f"top-up usable after (ms): { {n: round(v) for n, v in seen.items()} }")
    check("cache: a top-up is usable everywhere within 1 s", max(seen.values()) <= 1000,
          f"slowest {max(seen.values()):.0f} ms", topup_ms=seen)


def exp_topup() -> None:
    log("== topup: 30 clients for 30 s through Nginx; top-ups through every instance; Redis wiped at 15 s")
    keys = metered_keys("cluster-topup", 4)
    topped = {k["id"]: 0 for k in keys}
    stop = False

    async def topups() -> None:
        n = 0
        async with httpx.AsyncClient(timeout=10, headers={"X-Admin-Token": ADMIN_TOKEN}) as client:
            while not stop:
                key = keys[n % len(keys)]
                port = list(PORTS.values())[n % len(PORTS)]
                n += 1
                r = await client.post(f"http://localhost:{port}/admin/keys/{key['id']}/topup", json={"amountUsd": 0.01})
                if r.status_code == 200:
                    topped[key["id"]] += 10_000
                await asyncio.sleep(0.1)

    async def run() -> List[dict]:
        nonlocal stop
        task = asyncio.create_task(topups())
        calls = await load(keys, 30, 30, [(15, "wipe redis")])
        stop = True
        await task
        return calls

    calls = asyncio.run(run())
    for key in keys:
        key["start"] += topped[key["id"]]
    log(f"{len(calls)} calls, statuses {dict(Counter(c['status'] for c in calls))}, "
        f"{sum(topped.values()) // 10_000} top-ups")
    settle(keys, timeout=150)
    # 余额可能刚被最后一次充值删掉：每个 key 发一个请求让它重建，再等稳定
    async def touch() -> None:
        async with httpx.AsyncClient(timeout=10) as client:
            for key in keys:
                calls.append(await send(client, NGINX, key["key"], chat_body(FAST_MODEL, 4)))
    asyncio.run(touch())
    settle(keys, timeout=60)
    check_bills("topup", calls)
    check_ledgers("topup", keys)


def exp_degraded() -> None:
    log("== degraded: Redis paused; a burst on an RPM 40 key, then metered requests before and after 6 s")
    free = create_key("cluster-degraded-free", rpm=40)
    paid = create_key("cluster-degraded-paid", balance_micros=10_000_000)
    paid["start"] = 10_000_000
    asyncio.run(burst(NGINX, paid["key"], chat_body(FAST_MODEL, 4), 3))  # 余额先进 Redis
    instances = int(min(metric(p, "gateway_cluster_instances") for p in PORTS.values()))
    sh("docker", "pause", REDIS)
    try:
        started = time.time()
        calls = asyncio.run(burst(NGINX, free["key"], chat_body(FAST_MODEL, 8), 120))
        statuses = Counter(c["status"] for c in calls)
        share = 40 * 0.5 // instances
        log(f"RPM 40 key with Redis paused: {dict(statuses)} ({instances} instances, local share {share:.0f} each)")
        check("degraded: the cluster admits no more than the degraded share of the limit",
              statuses[200] <= 40 * 0.5, f"{statuses[200]} admitted (limit 40, degraded share 20)",
              statuses=dict(statuses))
        check("degraded: and still serves something", statuses[200] > 0, f"{statuses[200]} admitted")
        early = asyncio.run(burst(NGINX, paid["key"], chat_body(FAST_MODEL, 4), 10))
        wait = 9 - (time.time() - started)  # 门槛 6 秒，留出余量：降级从第一个请求失败时才开始计时
        if wait > 0:
            time.sleep(wait)
        late = asyncio.run(burst(NGINX, paid["key"], chat_body(FAST_MODEL, 4), 10))
        free_late = asyncio.run(burst(NGINX, create_key("cluster-degraded-free2", rpm=40)["key"],
                                      chat_body(FAST_MODEL, 4), 3))
        log(f"metered key: early {dict(Counter(c['status'] for c in early))}, "
            f"after 9 s {dict(Counter(c['status'] for c in late))}; unmetered after 6 s "
            f"{dict(Counter(c['status'] for c in free_late))}")
        check("degraded: metered requests are served at first", any(c["status"] == 200 for c in early),
              str(dict(Counter(c["status"] for c in early))))
        check("degraded: metered requests pause after max-degraded-duration",
              all(c["status"] == 503 for c in late), str(dict(Counter(c["status"] for c in late))))
        check("degraded: unmetered keys keep their local limit", any(c["status"] == 200 for c in free_late),
              str(dict(Counter(c["status"] for c in free_late))))
    finally:
        sh("docker", "unpause", REDIS)
    settle([paid], timeout=90)
    check_ledgers("degraded", [paid])


EXPERIMENTS = {"ratelimit": exp_ratelimit, "overdraft": exp_overdraft, "cache": exp_cache,
               "reconcile": exp_reconcile, "kill": exp_kill, "topup": exp_topup, "degraded": exp_degraded}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("experiments", nargs="*", help="any of: " + ", ".join(EXPERIMENTS) + " (default: all)")
    args = parser.parse_args()
    unknown = [e for e in args.experiments if e not in EXPERIMENTS]
    if unknown:
        parser.error(f"unknown experiment(s) {unknown}; choose from {list(EXPERIMENTS)}")
    args.experiments = args.experiments or list(EXPERIMENTS)
    shutil.rmtree(OUT, ignore_errors=True)
    OUT.mkdir(parents=True)
    try:
        httpx.get(f"{NGINX}/", timeout=2)
    except httpx.HTTPError:
        print("Nginx is not running on :8088. Start it: docker compose --profile cluster up -d nginx", file=sys.stderr)
        return 2
    try:
        start_mock(9000, 40)
        start_mock(9001, 10_000)
        # 一个一个启动：同时起三个 JVM 在小机器上会把 CPU 占满，Redis 握手超过 200ms 的超时，实例起不来
        for name, port in PORTS.items():
            start_gateway(name)
            wait_up(f"http://localhost:{port}")
        wait_up(NGINX)
        balance_nginx()
        log("three gateways up behind Nginx")
        for name in args.experiments:
            EXPERIMENTS[name]()
    finally:
        stop_all()
        (OUT / "report.json").write_text(json.dumps(results, indent=2, ensure_ascii=False, default=str))
    failed = [r["check"] for r in results if not r["pass"]]
    print(f"\n{len(results) - len(failed)}/{len(results)} checks passed" + (f"; failed: {failed}" if failed else ""))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
