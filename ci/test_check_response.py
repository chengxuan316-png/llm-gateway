#!/usr/bin/env python3
"""Tests for check_response.py: it must pass the right answer and catch the near misses.

Each wrong case here once got past a weaker check ("has some content and a [DONE]"):

    python3 ci/test_check_response.py
"""

import json
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from check_response import check_normal, check_stream, expected_text  # noqa: E402

TOKENS = 5


def chunk(content=None, finish=None, role=None):
    delta = {}
    if role:
        delta["role"] = role
    if content is not None:
        delta["content"] = content
    return {"object": "chat.completion.chunk", "choices": [{"index": 0, "delta": delta, "finish_reason": finish}]}


def sse(*payloads):
    lines = []
    for p in payloads:
        if isinstance(p, tuple):  # (event name, data)
            lines.append(f"event: {p[0]}\ndata: {p[1]}\n")
        else:
            lines.append(f"data: {p if isinstance(p, str) else json.dumps(p)}\n")
    return "\n".join(lines) + "\n"


def good_stream(tokens=TOKENS):
    return [chunk("", role="assistant")] + [chunk(f"tok{i} ") for i in range(tokens)] + [
        chunk(finish="stop"), {"object": "chat.completion.chunk", "choices": [],
                               "usage": {"prompt_tokens": 10, "completion_tokens": tokens}}, "[DONE]"]


class StreamTests(unittest.TestCase):

    def test_the_full_answer_passes(self):
        self.assertEqual(check_stream(sse(*good_stream()), TOKENS), [])

    def test_keep_alive_comments_and_crlf_are_fine(self):
        raw = ": keep-alive\n\n" + sse(*good_stream()).replace("\n", "\r\n")
        self.assertEqual(check_stream(raw, TOKENS), [])

    def test_only_done(self):
        self.assertTrue(check_stream(sse("[DONE]"), TOKENS))

    def test_one_token_then_done(self):
        payloads = [chunk("tok0 "), chunk(finish="stop"), "[DONE]"]
        problems = check_stream(sse(*payloads), TOKENS)
        self.assertTrue(any("text is 'tok0 '" in p for p in problems), problems)

    def test_an_error_after_the_text(self):
        payloads = good_stream()[:-1] + [{"error": {"message": "upstream reset", "type": "server_error"}}, "[DONE]"]
        problems = check_stream(sse(*payloads), TOKENS)
        self.assertTrue(any("error in the stream" in p for p in problems), problems)

    def test_an_error_event(self):
        payloads = good_stream()[:-1] + [("error", '{"message":"boom"}'), "[DONE]"]
        self.assertTrue(any("error event" in p for p in check_stream(sse(*payloads), TOKENS)))

    def test_no_done(self):
        self.assertIn("no [DONE]", check_stream(sse(*good_stream()[:-1]), TOKENS))

    def test_events_after_done(self):
        payloads = good_stream() + [chunk("late ")]
        self.assertTrue(any("after [DONE]" in p for p in check_stream(sse(*payloads), TOKENS)))

    def test_no_finish_reason(self):
        payloads = [p for p in good_stream() if not (isinstance(p, dict) and p.get("choices")
                                                     and p["choices"][0]["finish_reason"] == "stop")]
        self.assertTrue(any("finish_reason stop" in p for p in check_stream(sse(*payloads), TOKENS)))

    def test_text_after_the_finish(self):
        payloads = good_stream()
        payloads.insert(-2, chunk("extra "))
        problems = check_stream(sse(*payloads), TOKENS)
        self.assertTrue(any("after finish_reason" in p for p in problems), problems)

    def test_garbage_lines(self):
        self.assertTrue(check_stream("HTTP/1.1 500\n" + sse(*good_stream()), TOKENS))


class NormalTests(unittest.TestCase):

    def body(self, content=None, finish="stop", completion=TOKENS):
        return json.dumps({"object": "chat.completion",
                           "choices": [{"index": 0, "message": {"role": "assistant",
                                                                "content": expected_text(TOKENS) if content is None else content},
                                        "finish_reason": finish}],
                           "usage": {"prompt_tokens": 10, "completion_tokens": completion}})

    def test_the_full_answer_passes(self):
        self.assertEqual(check_normal(self.body(), TOKENS), [])

    def test_empty_content(self):
        self.assertTrue(check_normal(self.body(content=""), TOKENS))

    def test_short_content(self):
        self.assertTrue(check_normal(self.body(content="tok0 "), TOKENS))

    def test_wrong_usage(self):
        self.assertTrue(check_normal(self.body(completion=1), TOKENS))

    def test_cut_off(self):
        self.assertTrue(check_normal(self.body(finish="length"), TOKENS))

    def test_error_body(self):
        self.assertTrue(check_normal(json.dumps({"error": {"message": "no"}}), TOKENS))


if __name__ == "__main__":
    unittest.main(verbosity=1)
