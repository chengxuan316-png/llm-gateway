"""Chaos run: two gateway instances under load while Redis, MySQL or an instance fail.

Starts two mock upstreams, two gateway instances (:8081, :8082) on the shared
MySQL and Redis from docker compose, drives mixed streaming / non-streaming
traffic at both, injects the chosen faults, waits for everything to settle,
then checks the invariants that billing relies on:

  1. every request the client saw succeed has exactly one usage row;
  2. MySQL balance = starting balance - sum of usage costs (nothing charged twice);
  3. Redis balance = MySQL balance (the two ledgers agree).

Usage (from the repo root, after ./mvnw -DskipTests package and docker compose up -d mysql redis):

    python3 chaos/run.py --scenario redis     # Redis unreachable for 15s, data kept
    python3 chaos/run.py --scenario mysql     # MySQL unreachable for 20s
    python3 chaos/run.py --scenario mysql-long  # MySQL unreachable for 150s
    python3 chaos/run.py --scenario kill      # kill -9 one gateway, restart it
    python3 chaos/run.py --scenario all       # all three, one after another
    python3 chaos/run.py --scenario none      # baseline, no faults

Logs and a JSON report go to chaos/out/<scenario>/.
"""

import secrets
import argparse
import asyncio
import glob
import json
import os
import random
import shutil
import signal
import subprocess
import sys
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Dict, List, Optional

import httpx

ROOT = Path(__file__).resolve().parents[1]
ADMIN_TOKEN = secrets.token_hex(32)
REDIS = "llm-gateway-redis-1"
MYSQL = "llm-gateway-mysql-1"
MODEL = "mock-gpt-ha"
KEYS = 4
START_USD = 10
START_MICROS = START_USD * 1_000_000

SCENARIOS = {
    # (seconds after load starts, action)
    "none": [],
    "redis": [(15, "pause_redis"), (30, "unpause_redis")],
    "mysql": [(15, "pause_mysql"), (35, "unpause_mysql")],
    "kill": [(15, "kill_b"), (20, "restart_b")],
    "mysql-long": [(10, "pause_mysql"), (160, "unpause_mysql")],
    "all": [(10, "pause_redis"), (22, "unpause_redis"),
            (32, "pause_mysql"), (50, "unpause_mysql"),
            (60, "kill_b"), (65, "restart_b")],
}
DURATION = {"none": 30, "redis": 45, "mysql": 50, "kill": 40, "mysql-long": 175, "all": 85}


@dataclass
class Call:
    started: float
    instance: str
    key_id: int
    stream: bool
    outcome: str = "pending"      # ok | partial | http_<code> | conn_error | timeout
    request_id: Optional[str] = None
    detail: str = ""
    latency_ms: float = 0.0


@dataclass
class Run:
    scenario: str
    out: Path
    t0: float = 0.0
    calls: List[Call] = field(default_factory=list)
    events: List[str] = field(default_factory=list)
    procs: Dict[str, subprocess.Popen] = field(default_factory=dict)
    gateway_args: List[str] = field(default_factory=list)
    jar: Optional[str] = None
    journal_root: Optional[Path] = None

    def log(self, msg: str) -> None:
        line = f"[{time.time() - self.t0:6.1f}s] {msg}" if self.t0 else msg
        self.events.append(line)
        print(line, flush=True)


# ------------------------------------------------------------------ processes

def sh(*args: str) -> str:
    return subprocess.run(args, check=True, capture_output=True, text=True).stdout.strip()


def sql(query: str) -> List[List[str]]:
    out = sh("docker", "exec", MYSQL, "sh", "-c", 'MYSQL_PWD="$MYSQL_PASSWORD" exec mysql -ugateway llm_gateway -N -B -e "$1"', "sh", query)
    return [line.split("\t") for line in out.splitlines() if line]


def redis_get(key: str) -> Optional[str]:
    value = sh("docker", "exec", REDIS, "redis-cli", "GET", key)
    return value or None


def start_mock(run: Run, port: int) -> None:
    log = open(run.out / f"mock-{port}.log", "w")
    run.procs[f"mock-{port}"] = subprocess.Popen(
        ["java", f"-Dport={port}", "-Dttft=40", "-Dinterval=10", "-Dtokens=10", "mock/MockLlm.java"],
        cwd=ROOT, stdout=log, stderr=subprocess.STDOUT)


def start_gateway(run: Run, name: str, port: int) -> None:
    jar = run.jar or sorted(glob.glob(str(ROOT / "target" / "llm-gateway-*.jar")))[-1]
    log = open(run.out / f"gateway-{name}.log", "a")
    env = {**os.environ, "GATEWAY_ADMIN_TOKEN": ADMIN_TOKEN}
    run.procs[name] = subprocess.Popen(
        ["java", "-jar", jar, f"--server.port={port}",
         f"--gateway.quota.usage-journal-dir={(run.journal_root or run.out) / f'journal-{name}'}",
         f"--gateway.quota.usage-legacy-spill-dir={run.out / 'no-legacy'}",
         # 被 kill -9 的实例上的在途预扣，20 秒后退回（默认 15 分钟，测试等不了）
         "--gateway.quota.reservation-timeout=20s", *run.gateway_args],
        cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT)


def wait_up(port: int, timeout: float = 60) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if httpx.get(f"http://localhost:{port}/v1/models", timeout=1).status_code in (200, 401):
                return
        except httpx.HTTPError:
            pass
        time.sleep(0.3)
    raise RuntimeError(f"gateway on :{port} did not come up")


def stop_all(run: Run) -> None:
    for name, proc in run.procs.items():
        if proc.poll() is None:
            proc.send_signal(signal.SIGTERM)
    for proc in run.procs.values():
        try:
            proc.wait(10)
        except subprocess.TimeoutExpired:
            proc.kill()
    for container in (REDIS, MYSQL):
        subprocess.run(["docker", "unpause", container], capture_output=True)


# ------------------------------------------------------------------ faults

def act(run: Run, action: str) -> None:
    run.log(f"FAULT {action}")
    if action in ("pause_redis", "unpause_redis"):
        sh("docker", action.split("_")[0], REDIS)
    elif action in ("pause_mysql", "unpause_mysql"):
        sh("docker", action.split("_")[0], MYSQL)
    elif action == "kill_b":
        run.procs["b"].kill()  # SIGKILL: no shutdown hooks, no flush
        run.procs["b"].wait()
    elif action == "restart_b":
        start_gateway(run, "b", 8082)


async def faults(run: Run) -> None:
    for at, action in SCENARIOS[run.scenario]:
        delay = run.t0 + at - time.time()
        if delay > 0:
            await asyncio.sleep(delay)
        await asyncio.to_thread(act, run, action)


# ------------------------------------------------------------------ load

async def worker(run: Run, client: httpx.AsyncClient, keys: List[dict], end: float) -> None:
    while time.time() < end:
        key = random.choice(keys)
        instance = random.choice(["a", "b"])
        port = 8081 if instance == "a" else 8082
        stream = random.random() < 0.5
        call = Call(started=time.time() - run.t0, instance=instance, key_id=key["id"], stream=stream)
        run.calls.append(call)
        body = {"model": MODEL, "stream": stream, "max_tokens": 32,
                "messages": [{"role": "user", "content": "hi"}]}
        sent = time.perf_counter()
        try:
            async with client.stream("POST", f"http://localhost:{port}/v1/chat/completions", json=body,
                                     headers={"Authorization": f"Bearer {key['key']}"}) as response:
                call.request_id = response.headers.get("x-request-id")
                text = (await response.aread()).decode(errors="replace")
                if response.status_code != 200:
                    call.outcome = f"http_{response.status_code}"
                    call.detail = text[:200]
                elif stream:
                    call.outcome = "ok" if "data: [DONE]" in text else "partial"
                else:
                    call.outcome = "ok" if '"choices"' in text else "partial"
        except httpx.TimeoutException as error:
            call.outcome, call.detail = "timeout", type(error).__name__
        except httpx.HTTPError as error:
            call.outcome, call.detail = "conn_error", type(error).__name__
            await asyncio.sleep(0.2)  # a dead instance answers instantly; don't spin
        call.latency_ms = (time.perf_counter() - sent) * 1000


async def drive(run: Run, keys: List[dict], concurrency: int) -> None:
    end = run.t0 + DURATION[run.scenario]
    limits = httpx.Limits(max_connections=concurrency * 2)
    async with httpx.AsyncClient(timeout=httpx.Timeout(15, connect=2), limits=limits) as client:
        await asyncio.gather(faults(run), *(worker(run, client, keys, end) for _ in range(concurrency)))


# ------------------------------------------------------------------ settle and check

def metric(port: int, name: str) -> Dict[str, float]:
    """Samples of one metric from an instance's /actuator/prometheus, keyed by their label string."""
    try:
        text = httpx.get(f"http://localhost:{port}/actuator/prometheus", timeout=2).text
    except httpx.HTTPError:
        return {}
    samples = {}
    for line in text.splitlines():
        if line.startswith(name):
            labels, _, value = line.rpartition(" ")
            samples[labels[len(name):]] = float(value)
    return samples


def journal_lag() -> float:
    return sum(sum(metric(port, "gateway_usage_journal_lag_bytes").values()) for port in (8081, 8082))


def reservations(key_ids: List[int]) -> int:
    return sum(int(sh("docker", "exec", REDIS, "redis-cli", "ZCARD", f"gw:{{k{k}}}:resv") or 0) for k in key_ids)


def settle(run: Run, key_ids: List[int], timeout: float = 150) -> None:
    """Wait until the journals are drained, nothing awaits reconciliation, no reservation is
    in flight, and the row count has been stable for a while."""
    ids = ",".join(map(str, key_ids))
    last, stable_since, deadline = None, time.time(), time.time() + timeout
    while time.time() < deadline:
        rows, pending = sql(f"SELECT COUNT(*), COALESCE(SUM(redis_pending),0) FROM usage_logs WHERE key_id IN ({ids})")[0]
        state = (rows, pending, journal_lag(), reservations(key_ids))
        if state != last:
            last, stable_since = state, time.time()
        if pending == "0" and state[2] == 0 and state[3] == 0 and time.time() - stable_since > 8:
            run.log(f"settled: rows={rows} pending=0 journal lag=0 reservations in flight=0")
            return
        time.sleep(1)
    run.log(f"NOT settled after {timeout}s: rows/pending/journal lag/reservations={last}")


def check(run: Run, keys: List[dict]) -> dict:
    ids = ",".join(str(k["id"]) for k in keys)
    rows = {r[0]: r for r in sql(
        f"SELECT request_id, key_id, cost_micros, provider, outcome, attempts FROM usage_logs WHERE key_id IN ({ids})")}
    outcomes: Dict[str, int] = {}
    for call in run.calls:
        outcomes[call.outcome] = outcomes.get(call.outcome, 0) + 1

    ok = [c for c in run.calls if c.outcome == "ok"]
    missing = [c for c in ok if c.request_id not in rows]
    seen = {c.request_id for c in run.calls if c.request_id}
    unseen_rows = [rid for rid in rows if rid not in seen]

    ledgers = []
    for key in keys:
        spent = sum(int(r[2]) for r in rows.values() if int(r[1]) == key["id"])
        db = int(sql(f"SELECT balance_micros FROM api_keys WHERE id = {key['id']}")[0][0])
        redis = redis_get(f"gw:{{k{key['id']}}}:bal")
        ledgers.append({"key": key["id"], "spent": spent, "db": db, "expected_db": START_MICROS - spent,
                        "redis": None if redis is None else int(redis)})

    report = {
        "scenario": run.scenario,
        "calls": len(run.calls),
        "outcomes": outcomes,
        "usage_rows": len(rows),
        "invariant_1_missing_rows": [asdict(c) for c in missing],
        "rows_without_client_response": len(unseen_rows),
        "ledgers": ledgers,
    }

    print("\n==== result:", run.scenario, "====")
    print("client calls:", len(run.calls), outcomes)
    for kind, stream in (("non-stream", False), ("stream", True)):
        lat = sorted(c.latency_ms for c in ok if c.stream == stream)
        if lat:
            pct = lambda q: lat[min(len(lat) - 1, int(q * len(lat)))]
            print(f"latency {kind:<10} p50 {pct(.5):6.1f} ms  p99 {pct(.99):6.1f} ms  (n={len(lat)})")
            report[f"latency_{kind}"] = {"p50": pct(.5), "p99": pct(.99), "n": len(lat)}
    print("usage rows:", len(rows), "| rows for requests the client never got headers for:", len(unseen_rows))
    by_instance: Dict[str, int] = {}
    for c in missing:
        by_instance[c.instance] = by_instance.get(c.instance, 0) + 1
    verdict(len(missing) == 0,
            f"1. every successful request has one usage row (missing {len(missing)}, by instance {by_instance})")
    if missing:
        span = (min(c.started for c in missing), max(c.started for c in missing))
        print(f"      missing rows were sent between {span[0]:.1f}s and {span[1]:.1f}s")
    verdict(all(l["db"] == l["expected_db"] for l in ledgers),
            "2. MySQL balance = start - sum(cost) " + str([l["db"] - l["expected_db"] for l in ledgers]))
    verdict(all(l["redis"] is None or l["redis"] == l["db"] for l in ledgers),
            "3. Redis balance = MySQL balance (redis - db: "
            + str([None if l["redis"] is None else l["redis"] - l["db"] for l in ledgers]) + ")")
    return report


def verdict(ok: bool, text: str) -> None:
    print(("  PASS  " if ok else "  FAIL  ") + text)


# ------------------------------------------------------------------ main

def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--scenario", choices=sorted(SCENARIOS), default="none")
    parser.add_argument("--concurrency", type=int, default=30)
    parser.add_argument("--gateway-arg", action="append", default=[],
                        help="extra argument for both gateway instances, e.g. --gateway-arg=--gateway.quota.usage-journal-fsync-interval=0")
    parser.add_argument("--label", default="", help="suffix for the output directory")
    parser.add_argument("--journal-root", type=Path,
                        help="put the journals somewhere else, e.g. /dev/shm to take the disk out of the picture")
    parser.add_argument("--jar", help="gateway jar to run instead of target/ (for A/B against an older build)")
    args = parser.parse_args()

    out = ROOT / "chaos" / "out" / (args.scenario + (f"-{args.label}" if args.label else ""))
    shutil.rmtree(out, ignore_errors=True)
    out.mkdir(parents=True)
    journal_root = None
    if args.journal_root:
        journal_root = args.journal_root / f"chaos-{args.scenario}-{args.label}"
        shutil.rmtree(journal_root, ignore_errors=True)
    run = Run(args.scenario, out, gateway_args=args.gateway_arg, jar=args.jar, journal_root=journal_root)
    try:
        start_mock(run, 9000)
        start_mock(run, 9001)
        start_gateway(run, "a", 8081)
        start_gateway(run, "b", 8082)
        wait_up(8081)
        wait_up(8082)
        admin = httpx.Client(base_url="http://localhost:8081", headers={"X-Admin-Token": ADMIN_TOKEN})
        keys = [admin.post("/admin/keys", json={"name": f"chaos-{args.scenario}-{i}", "balanceUsd": START_USD}).json()
                for i in range(KEYS)]

        run.t0 = time.time()
        run.log(f"load: {args.concurrency} clients for {DURATION[args.scenario]}s against :8081 and :8082")
        asyncio.run(drive(run, keys, args.concurrency))
        run.log("load done")
        for name, port in (("a", 8081), ("b", 8082)):
            appended = metric(port, "gateway_usage_journal_append_seconds")
            quantiles = {k: v * 1e6 for k, v in appended.items() if "quantile" in k}
            if quantiles:
                marker = 'quantile="'
                quote = '"'
                run.log(f"journal append on {name} (µs): " + ", ".join(
                    f"p{float(k.split(marker, 1)[1].split(quote, 1)[0]) * 100:g} {v:.0f}" for k, v in sorted(quantiles.items())))
        if run.procs["b"].poll() is not None:
            run.log("instance b is down at the end of the load")
        settle(run, [k["id"] for k in keys])
        report = check(run, keys)
        report["events"] = run.events
        (out / "report.json").write_text(json.dumps(report, indent=2, ensure_ascii=False))
        failed = report["invariant_1_missing_rows"] or any(
            l["db"] != l["expected_db"] or (l["redis"] is not None and l["redis"] != l["db"]) for l in report["ledgers"])
        return 1 if failed else 0
    finally:
        stop_all(run)


if __name__ == "__main__":
    sys.exit(main())
