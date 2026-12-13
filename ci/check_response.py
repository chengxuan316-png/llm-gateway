#!/usr/bin/env python3
"""Check a chat completion response from the gateway against what the mock upstream sends.

The mock answers every request with the same text: "tok0 tok1 ... tok{N-1} " (N tokens, each "tok<i> "),
10 prompt tokens and N completion tokens. So a correct response can be checked exactly, not just for
"some content and a [DONE]":

    python3 ci/check_response.py stream  <file> <tokens>
    python3 ci/check_response.py normal  <file> <tokens>

Streaming responses are parsed as Server-Sent Events. The check fails when:
  - a line is not a valid SSE field, or a data payload is neither JSON nor [DONE];
  - there is an error event (event: error, or a payload with an "error" object), anywhere;
  - [DONE] is missing, appears more than once, or is not the last event;
  - the concatenated text is not exactly the expected text (catches a stream cut short after one token);
  - there is no finish_reason "stop", more than one, or text arrives after it.

Exits 0 when the response is right; otherwise prints why and exits 1. Standard library only.
"""

import json
import sys


def expected_text(tokens: int) -> str:
    return "".join(f"tok{i} " for i in range(tokens))


def check_stream(raw: str, tokens: int) -> list:
    problems = []
    events = []  # (event name, data) in order
    event_name, data_lines = None, []

    def flush():
        nonlocal event_name, data_lines
        if data_lines:
            events.append((event_name, "\n".join(data_lines)))
        elif event_name is not None:
            events.append((event_name, ""))
        event_name, data_lines = None, []

    for number, line in enumerate(raw.replace("\r\n", "\n").split("\n"), start=1):
        if line == "":
            flush()
        elif line.startswith(":"):
            continue  # comment / keep-alive
        elif line.startswith("data:"):
            data_lines.append(line[5:].lstrip(" "))
        elif line.startswith("event:"):
            event_name = line[6:].strip()
        elif line.startswith(("id:", "retry:")):
            continue
        else:
            problems.append(f"line {number} is not an SSE field: {line[:80]!r}")
    flush()

    if not events:
        return problems + ["the stream is empty"]

    done_at = [i for i, (_, data) in enumerate(events) if data == "[DONE]"]
    if not done_at:
        problems.append("no [DONE]")
    elif len(done_at) > 1:
        problems.append(f"[DONE] appears {len(done_at)} times")
    elif done_at[0] != len(events) - 1:
        problems.append("events arrive after [DONE]")

    text, content_chunks, stops, text_after_stop = [], 0, 0, False
    for name, data in events:
        if name == "error":
            problems.append(f"error event: {data[:200]}")
            continue
        if data == "[DONE]":
            continue
        try:
            chunk = json.loads(data)
        except json.JSONDecodeError:
            problems.append(f"payload is not JSON: {data[:80]!r}")
            continue
        if not isinstance(chunk, dict):
            problems.append(f"payload is not an object: {data[:80]!r}")
            continue
        if "error" in chunk:
            problems.append(f"error in the stream: {json.dumps(chunk['error'])[:200]}")
            continue
        for choice in chunk.get("choices") or []:
            piece = (choice.get("delta") or {}).get("content")
            if piece:
                if stops:
                    text_after_stop = True
                text.append(piece)
                content_chunks += 1
            if choice.get("finish_reason") == "stop":
                stops += 1
            elif choice.get("finish_reason") not in (None, "stop"):
                problems.append(f"finish_reason {choice.get('finish_reason')!r}")

    got = "".join(text)
    if got != expected_text(tokens):
        problems.append(f"text is {got!r}, expected {expected_text(tokens)!r} ({content_chunks} content chunks)")
    if stops != 1:
        problems.append(f"{stops} chunks with finish_reason stop, expected 1")
    if text_after_stop:
        problems.append("text arrives after finish_reason stop")
    return problems


def check_normal(raw: str, tokens: int) -> list:
    try:
        body = json.loads(raw)
    except json.JSONDecodeError:
        return [f"response is not JSON: {raw[:80]!r}"]
    if not isinstance(body, dict):
        return ["response is not a JSON object"]
    if "error" in body:
        return [f"error response: {json.dumps(body['error'])[:200]}"]
    problems = []
    choices = body.get("choices") or []
    if len(choices) != 1:
        return [f"{len(choices)} choices, expected 1"]
    message = choices[0].get("message") or {}
    if message.get("content") != expected_text(tokens):
        problems.append(f"content is {message.get('content')!r}, expected {expected_text(tokens)!r}")
    if choices[0].get("finish_reason") != "stop":
        problems.append(f"finish_reason is {choices[0].get('finish_reason')!r}")
    usage = body.get("usage") or {}
    if usage.get("prompt_tokens") != 10 or usage.get("completion_tokens") != tokens:
        problems.append(f"usage is {usage}, expected 10 prompt and {tokens} completion tokens")
    return problems


def main(argv: list) -> int:
    if len(argv) != 4 or argv[1] not in ("stream", "normal"):
        print(__doc__)
        return 2
    with open(argv[2], encoding="utf-8") as handle:
        raw = handle.read()
    tokens = int(argv[3])
    problems = check_stream(raw, tokens) if argv[1] == "stream" else check_normal(raw, tokens)
    for problem in problems:
        print(f"  {argv[1]} response: {problem}")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
