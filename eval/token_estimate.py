"""How far off is the gateway's token estimate, per model and per kind of content?

When an upstream doesn't report usage (client hung up mid-stream, stream cut off), the bill is the
gateway's estimate. This script measures that estimate against real usage: it sends a fixed set of
prompts in four categories through the gateway, where shadow estimation is on (every request is
billed with the real usage AND estimated the same way as when usage is missing), then prints:

  - completion_mape  mean |estimate - real| / real with the tokenizer (what bills use now)
  - chunk_mape       the same for the old method: one streamed chunk = one token
  - prompt_mape      the prompt-side estimate
  - suggested calibration factors to paste into application.yml

Run against real providers (costs a few cents per model):

    # 1. gateway with shadow estimation on, provider keys in the environment
    java -jar target/llm-gateway-*.jar --gateway.quota.estimate-shadow-rate=1
    # 2. this script (python3 + httpx)
    python3 eval/token_estimate.py --admin-token "$GATEWAY_ADMIN_TOKEN" --models gpt deepseek-flash claude-haiku

Results also go to eval/out/token-estimate-<time>.json.
"""

import argparse
import asyncio
import json
import re
import sys
import time
from pathlib import Path
from typing import Dict, List

import httpx

CATEGORIES: Dict[str, List[str]] = {
    "zh": [
        "用大约 200 字介绍杭州西湖的历史和主要景点。",
        "写一封 150 字左右的邮件，向房东说明下个月要搬走，并约时间退押金。",
        "用通俗的话解释什么是通货膨胀，举两个生活中的例子，300 字以内。",
        "列出去成都旅行三天的行程，每天三个地点，每个地点一句话说明。",
        "把这句话改得更正式：我们这个功能下周可能做不完，得往后推几天。给出三种写法。",
        "写一段 200 字的产品介绍：一款可以自动整理会议纪要的手机应用。",
        "解释 TCP 三次握手的过程，以及为什么不能是两次。",
        "用三段话总结《三体》第一部的主要情节，不要剧透结局。",
    ],
    "en": [
        "Describe the history of the Brooklyn Bridge in about 200 words.",
        "Write a short email to a landlord giving notice that you will move out next month.",
        "Explain inflation in plain language with two everyday examples, under 250 words.",
        "Plan a three-day trip to Kyoto: three places a day, one sentence each.",
        "Rewrite this more formally, three ways: 'we probably won't finish this feature next week.'",
        "Write a 150-word product description for an app that summarises meetings.",
        "Explain the TCP three-way handshake and why two steps are not enough.",
        "Summarise the plot of Pride and Prejudice in three short paragraphs.",
    ],
    "code": [
        "Write a Python function that merges overlapping intervals, with a docstring and two tests.",
        "Write a Java class implementing an LRU cache with get and put in O(1). Code only.",
        "Write a SQL query: top 3 customers by total order amount per month, MySQL 8 syntax.",
        "Write a TypeScript React hook that debounces a value. Include a usage example.",
        "Write a bash script that backs up a directory to a timestamped tar.gz and keeps the last 5.",
        "Write a Go HTTP handler that returns the current time as JSON, with error handling.",
        "Implement binary search in C, iterative, with comments explaining the loop invariant.",
        "Write a Python script that reads a CSV and prints the average of each numeric column.",
    ],
    "tool": [
        "帮我规划东京三天的行程，节奏轻松，一定要去浅草寺和 teamLab。",
        "Plan four days in Rome for a family with two kids, museums in the morning.",
        "我想在上海待两天，预算有限，主要想吃本帮菜和逛老街。",
        "Plan a weekend in Paris: one art museum, one market, and a river cruise.",
        "规划一下首尔五天的行程，第三天要去 DMZ，其他时间以购物和美食为主。",
        "Three days in Bangkok in July, avoid long outdoor walks at noon.",
    ],
}

TOOLS = [{
    "type": "function",
    "function": {
        "name": "plan_itinerary",
        "description": "Create a day-by-day travel itinerary.",
        "parameters": {
            "type": "object",
            "properties": {
                "city": {"type": "string"},
                "days": {"type": "integer"},
                "pace": {"type": "string", "enum": ["relaxed", "balanced", "busy"]},
                "must_see": {"type": "array", "items": {"type": "string"}},
                "notes": {"type": "string", "description": "Anything else the traveller asked for, in their language"},
                "plan": {"type": "array", "description": "One entry per day",
                         "items": {"type": "object", "properties": {
                             "day": {"type": "integer"},
                             "stops": {"type": "array", "items": {"type": "string"}}}}},
            },
            "required": ["city", "days", "plan"],
        },
    },
}]


def body(model: str, category: str, prompt: str) -> dict:
    request = {"model": model, "stream": True, "max_tokens": 700,
               "messages": [{"role": "system", "content": "You are a helpful assistant."},
                            {"role": "user", "content": prompt}]}
    if category == "tool":
        request["tools"] = TOOLS
        request["tool_choice"] = "required"
    return request


async def run_one(client: httpx.AsyncClient, gateway: str, key: str, model: str, category: str, prompt: str) -> dict:
    started = time.perf_counter()
    async with client.stream("POST", f"{gateway}/v1/chat/completions", json=body(model, category, prompt),
                             headers={"Authorization": f"Bearer {key}",
                                      "X-Gateway-Client": f"token-eval-{category}"}) as response:
        text = (await response.aread()).decode(errors="replace")
    return {"model": model, "category": category, "status": response.status_code,
            "tool_called": '"tool_calls"' in text, "seconds": round(time.perf_counter() - started, 1),
            "error": None if response.status_code == 200 else text[:300]}


async def run_all(gateway: str, key: str, models: List[str], repeat: int, concurrency: int) -> List[dict]:
    jobs = [(m, c, p) for m in models for c, prompts in CATEGORIES.items() for p in prompts for _ in range(repeat)]
    gate = asyncio.Semaphore(concurrency)
    done: List[dict] = []
    async with httpx.AsyncClient(timeout=httpx.Timeout(180, connect=10)) as client:
        async def guarded(job):
            async with gate:
                result = await run_one(client, gateway, key, *job)
                done.append(result)
                mark = "ok" if result["status"] == 200 else f"HTTP {result['status']}"
                print(f"  [{len(done)}/{len(jobs)}] {result['model']:<16} {result['category']:<5} {mark}", flush=True)
        await asyncio.gather(*(guarded(job) for job in jobs))
    return done


def factors(label: str):
    match = re.match(r"^(.+)\*([\d.]+)/([\d.]+)$", label or "")
    return (match.group(1), float(match.group(2)), float(match.group(3))) if match else (None, 1.0, 1.0)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--gateway", default="http://localhost:8080")
    parser.add_argument("--admin-token", required=True)
    parser.add_argument("--models", nargs="+", required=True)
    parser.add_argument("--repeat", type=int, default=1)
    parser.add_argument("--concurrency", type=int, default=4)
    args = parser.parse_args()

    admin = httpx.Client(base_url=args.gateway, headers={"X-Admin-Token": args.admin_token}, timeout=30)
    key = admin.post("/admin/keys", json={"name": f"token-eval-{int(time.time())}"}).raise_for_status().json()
    print(f"key {key['id']}: {sum(map(len, CATEGORIES.values())) * len(args.models) * args.repeat} requests")
    calls = asyncio.run(run_all(args.gateway, key["key"], args.models, args.repeat, args.concurrency))
    failed = [c for c in calls if c["status"] != 200]
    for call in failed[:5]:
        print(f"  failed: {call['model']} {call['category']}: {call['error']}")
    no_tool = [c for c in calls if c["category"] == "tool" and c["status"] == 200 and not c["tool_called"]]
    if no_tool:
        print(f"  note: {len(no_tool)} tool prompts answered without calling the tool")

    time.sleep(3)  # 让用量日志写进库
    rows = admin.get(f"/admin/keys/{key['id']}/estimate-accuracy", params={"hours": 6}).raise_for_status().json()["rows"]
    if not rows:
        print("\nNo shadow estimates were recorded. Start the gateway with --gateway.quota.estimate-shadow-rate=1",
              file=sys.stderr)
        return 1

    print(f"\n{'model':<16}{'category':<10}{'n':>4}{'real':>8}{'est':>8}{'tokenizer err':>15}{'chunk err':>11}"
          f"{'prompt err':>12}{'real/est':>10}")
    by_model: Dict[str, Dict[str, dict]] = {}
    for row in rows:
        category = row["client"].removeprefix("token-eval-")
        by_model.setdefault(row["model"], {})[category] = row
        pct = lambda v: "-" if v is None else f"{v * 100:.1f}%"
        print(f"{row['model']:<16}{category:<10}{row['requests']:>4}{row['completion_tokens']:>8}"
              f"{row['est_completion_tokens']:>8}{pct(row['completion_mape']):>15}{pct(row['chunk_mape']):>11}"
              f"{pct(row['prompt_mape']):>12}{row['completionRatio'] or 0:>10.3f}")

    print("\nSuggested calibration (current factor × real/estimated; the CJK factor from the zh prompts,"
          " the other factor from en + code + tool):")
    for model, cats in by_model.items():
        tokenizer, other, cjk = factors(next(iter(cats.values()))["estimator"])
        latin = [cats[c] for c in ("en", "code", "tool") if c in cats]
        real = sum(r["completion_tokens"] for r in latin)
        est = sum(r["est_completion_tokens"] for r in latin)
        new_other = other * real / est if est else other
        new_cjk = cjk * cats["zh"]["completionRatio"] if "zh" in cats and cats["zh"]["completionRatio"] else cjk
        print(f"  gateway.models.{model}.token-calibration: {new_other:.2f}")
        print(f"  gateway.models.{model}.token-calibration-cjk: {new_cjk:.2f}")

    out = Path(__file__).resolve().parent / "out"
    out.mkdir(exist_ok=True)
    path = out / f"token-estimate-{time.strftime('%Y%m%d-%H%M%S')}.json"
    path.write_text(json.dumps({"models": args.models, "calls": calls, "accuracy": rows}, indent=2, ensure_ascii=False))
    print(f"\nsaved {path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
