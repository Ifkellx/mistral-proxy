"""Offline regression tests for the empty-turn diagnostic and retry path."""
import contextlib
import io
import json
import sys
import threading
import time
import types
import unittest
from collections import deque
from pathlib import Path
from types import SimpleNamespace
from unittest import mock


ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))

for module_name in ("jsonpatch", "jsonpointer"):
    try:
        __import__(module_name)
    except ImportError:
        stub = types.ModuleType(module_name)
        if module_name == "jsonpatch":
            stub.apply_patch = lambda *args, **kwargs: None
        else:
            class JsonPointerException(Exception):
                pass
            stub.JsonPointerException = JsonPointerException
            stub.resolve_pointer = lambda *args, **kwargs: None
        sys.modules[module_name] = stub

_original_read_text = Path.read_text


def _read_text(path, *args, **kwargs):
    if str(path) == "/run/secrets/bridge.token":
        return "test-token"
    return _original_read_text(path, *args, **kwargs)


Path.read_text = _read_text

import dotenv  # noqa: E402

dotenv.dotenv_values = lambda *args, **kwargs: {"MISTRAL_API_KEY": "test-key"}

import app_server  # noqa: E402
import bridge  # noqa: E402


@contextlib.contextmanager
def captured():
    stream = io.StringIO()
    with contextlib.redirect_stdout(stream):
        yield stream


def events_from(stream):
    result = []
    for line in stream.getvalue().splitlines():
        try:
            result.append(json.loads(line))
        except ValueError:
            pass
    return result


class FakeWorker:
    def __init__(self, outcomes):
        self.outcomes = list(outcomes)
        self.sessions = 0
        self.calls = 0
        self.options = {
            "model": {"options": [
                {"value": "mistral-5-0-nano", "name": "Mistral 5 Nano",
                 "_meta": {"thinking_levels": ["low"]}},
            ]}
        }

    @contextlib.contextmanager
    def session(self):
        self.sessions += 1
        yield f"session-{self.sessions}", self.options

    def select(self, sid, key, value, options):
        return options

    def call(self, method, params, update=None):
        self.calls += 1
        outcome = self.outcomes.pop(0)
        for item in outcome.get("updates", []):
            update(item)
        return outcome["result"]


def make_bridge_with_worker(outcomes):
    worker = FakeWorker(outcomes)

    @contextlib.contextmanager
    def fake_worker(_self):
        yield worker

    return bridge.Bridge(), worker, fake_worker


class EmptyTurnTests(unittest.TestCase):
    def make_server(self, frames, stderr=("vibe stderr failure line",)):
        server = object.__new__(app_server.AppServer)
        server.state = threading.Lock()
        server.updates = {}
        server.failure = None
        server.retiring = threading.Event()
        server.expected_stop = threading.Event()
        server.stderr_lines = deque(maxlen=40)
        server.stderr_lines.extend(stderr)
        calls = []

        def fake_base_call(self, method, params, update=None):
            calls.append((method, params))
            bus = self.updates[params["sessionId"]]
            for frame in frames:
                bus.put(frame)
            return {}

        return server, calls, fake_base_call

    def test_successful_turn_returns_text_without_empty_diagnostic(self):
        frames = [
            {"method": "history/entryAdded", "params": {"entry": {
                "id": "e1", "role": "assistant", "type": "message",
                "content": [{"type": "text", "text": "hola"}],
                "outcome": {"type": "completed"},
            }}},
            {"method": "session/statsUpdated", "params": {"stats": {
                "sessionPromptTokens": 100, "sessionCompletionTokens": 5,
                "sessionCachedTokens": 0,
            }}},
            {"method": "turn/completed", "params": {"turn": {
                "status": "completed", "stopReason": "end_turn",
            }}},
        ]
        server, _, fake_base_call = self.make_server(frames)
        updates = []
        bridge.REQUEST_STATE.request_id = "req-success"
        bridge.REQUEST_STATE.attempt = 1
        with mock.patch.object(app_server.Transport, "call", fake_base_call):
            with captured() as output:
                result = server.call(
                    "session/prompt", {"sessionId": "s1", "prompt": [{"type": "text", "text": "hola"}]},
                    update=updates.append,
                )
        self.assertEqual(result["stopReason"], "end_turn")
        self.assertEqual(result["usage"]["outputTokens"], 5)
        self.assertEqual(updates, [{"sessionUpdate": "agent_message_chunk",
                                    "content": {"text": "hola"}}])
        events = events_from(output)
        self.assertNotIn("empty_turn", [event.get("event") for event in events])
        self.assertEqual([event["event"] for event in events], ["direct_turn"])
        self.assertEqual(events[0]["request_id"], "req-success")
        self.assertEqual(events[0]["answer_chars"], 4)

    def test_empty_turn_logs_safe_diagnostics_and_pending_events(self):
        frames = [
            {"method": "history/entryAdded", "params": {"entry": {
                "id": "e1", "role": "assistant", "type": "message",
                "content": [{"type": "thinking", "text": "private reasoning text"}],
                "outcome": {"type": "discarded"},
            }}},
            {"method": "session/statsUpdated", "params": {"stats": {
                "sessionPromptTokens": 12345, "sessionCompletionTokens": 1439,
                "sessionCachedTokens": 7,
            }}},
            {"method": "turn/completed", "params": {"turn": {
                "status": "completed", "stopReason": "end_turn",
            }}},
            {"method": "history/entryAdded", "params": {"entry": {
                "id": "late", "role": "assistant", "type": "message",
                "content": [{"type": "text", "text": "late answer"}],
                "outcome": {"type": "completed"},
            }}},
        ]
        server, _, fake_base_call = self.make_server(frames)
        updates = []
        bridge.REQUEST_STATE.request_id = "req-empty"
        bridge.REQUEST_STATE.attempt = 1
        with mock.patch.object(app_server.Transport, "call", fake_base_call):
            with captured() as output:
                result = server.call(
                    "session/prompt", {"sessionId": "s1", "prompt": [{"type": "text", "text": "hola"}]},
                    update=updates.append,
                )
        self.assertEqual(result["stopReason"], "cancelled")
        self.assertEqual(result["usage"]["outputTokens"], 1439)
        self.assertEqual(updates, [])
        events = events_from(output)
        empty = next(event for event in events if event.get("event") == "empty_turn")
        self.assertEqual(empty["request_id"], "req-empty")
        self.assertEqual(empty["attempt"], 1)
        self.assertEqual(empty["turn_status"], "completed")
        self.assertEqual(empty["turn_stop_reason"], "end_turn")
        self.assertEqual(empty["usage"]["outputTokens"], 1439)
        self.assertEqual(empty["stats"]["sessionCompletionTokens"], 1439)
        self.assertEqual(empty["event_counts"]["history/entryAdded"], 1)
        self.assertEqual(empty["entries"][0]["outcome"], "discarded")
        self.assertEqual(empty["entries"][0]["content"][0]["type"], "thinking")
        self.assertEqual(empty["pending_events"][0]["method"], "history/entryAdded")
        self.assertEqual(empty["pending_events"][0]["entry"]["content"][0]["text_chars"], 11)
        self.assertIn("vibe stderr failure line", empty["stderr_tail"])
        serialized = json.dumps(events, ensure_ascii=False)
        self.assertNotIn("private reasoning text", serialized)
        self.assertNotIn("late answer", serialized)
        direct = next(event for event in events if event.get("event") == "direct_turn")
        self.assertIsNone(direct["first_visible_s"])
        self.assertEqual(direct["answer_chars"], 0)
        self.assertEqual(direct["output_tokens"], 1439)

    def test_expected_stop_silences_app_server_failure_log(self):
        server = object.__new__(app_server.AppServer)
        server.expected_stop = threading.Event()
        server.expected_stop.set()
        server.failure = None
        server.process = SimpleNamespace(stdout=io.BytesIO(b""), poll=lambda: 143)
        with captured() as output:
            server.read_messages()
        self.assertEqual(output.getvalue(), "")
        self.assertIsNone(server.failure)

    def test_stderr_redaction(self):
        line = app_server._redact_stderr(
            "Authorization: Bearer secret-token api_key=abc123 password: hunter2"
        )
        self.assertNotIn("secret-token", line)
        self.assertNotIn("abc123", line)
        self.assertNotIn("hunter2", line)
        self.assertIn("<redacted>", line)

    def test_entry_summary_never_includes_entry_text(self):
        summary = app_server._summarize_entry({
            "role": "assistant", "type": "message", "outcome": {"type": "completed"},
            "content": [{"type": "text", "text": "do not log me"}],
        })
        self.assertNotIn("do not log me", json.dumps(summary))
        self.assertEqual(summary["content"][0]["text_chars"], 13)


class RetryTests(unittest.TestCase):
    def setUp(self):
        bridge.REQUEST_STATE.request_id = "req-retry"
        bridge.REQUEST_STATE.started = time.monotonic()
        bridge.REQUEST_STATE.attempt = 1

    def test_empty_turn_retries_once_and_returns_second_answer(self):
        empty = {"result": {"stopReason": "cancelled",
                            "usage": {"outputTokens": 1439, "inputTokens": 100}}}
        good = {"updates": [{"sessionUpdate": "agent_message_chunk",
                             "content": {"text": "respuesta"}}],
                "result": {"stopReason": "end_turn",
                           "usage": {"outputTokens": 12, "inputTokens": 100}}}
        instance, worker, fake_worker = make_bridge_with_worker([empty, good])
        with mock.patch.object(bridge.Bridge, "worker", fake_worker):
            with captured() as output:
                result = instance.generate("mistral-5-0-nano", "prompt", "low")
        self.assertEqual(result, ("respuesta", {"outputTokens": 12, "inputTokens": 100}, False))
        self.assertEqual(worker.sessions, 2)
        self.assertEqual(worker.calls, 2)
        events = events_from(output)
        retry = next(event for event in events if event.get("event") == "empty_retry")
        self.assertEqual(retry["request_id"], "req-retry")
        self.assertEqual(retry["reason"], "empty_assistant_text")
        self.assertEqual(retry["attempt"], 1)
        self.assertEqual(retry["usage"]["outputTokens"], 1439)

    def test_empty_turn_does_not_retry_after_elapsed_budget(self):
        bridge.REQUEST_STATE.started = time.monotonic() - 46
        empty = {"result": {"stopReason": "cancelled", "usage": {"outputTokens": 10}}}
        instance, worker, fake_worker = make_bridge_with_worker([empty])
        with mock.patch.object(bridge.Bridge, "worker", fake_worker):
            with captured() as output:
                with self.assertRaises(bridge.APIError) as context:
                    instance.generate("mistral-5-0-nano", "prompt", "low")
        self.assertEqual(context.exception.status, 502)
        self.assertEqual(context.exception.code, "empty_assistant_text")
        self.assertEqual(str(context.exception), "Vibe did not complete the prompt")
        self.assertEqual(worker.calls, 1)
        events = events_from(output)
        self.assertNotIn("empty_retry", [event.get("event") for event in events])
        failed = next(event for event in events if event.get("event") == "generation_failed")
        self.assertEqual(failed["attempt"], 1)
        self.assertEqual(failed["reason"], "empty_assistant_text")

    def test_second_empty_turn_fails_with_structured_code(self):
        empty = {"result": {"stopReason": "cancelled", "usage": {"outputTokens": 10}}}
        instance, worker, fake_worker = make_bridge_with_worker([empty, empty])
        with mock.patch.object(bridge.Bridge, "worker", fake_worker):
            with captured() as output:
                with self.assertRaises(bridge.APIError) as context:
                    instance.generate("mistral-5-0-nano", "prompt", "low")
        self.assertEqual(context.exception.status, 502)
        self.assertEqual(context.exception.code, "empty_assistant_text")
        self.assertEqual(worker.calls, 2)
        events = events_from(output)
        self.assertEqual([event.get("event") for event in events],
                         ["empty_retry", "generation_failed"])
        self.assertEqual(events[1]["attempt"], 2)

    def test_tool_attempt_is_not_retried(self):
        tool = {"updates": [{"sessionUpdate": "tool_call", "content": {}}],
                "result": {"stopReason": "end_turn", "usage": {}}}
        instance, worker, fake_worker = make_bridge_with_worker([tool])
        with mock.patch.object(bridge.Bridge, "worker", fake_worker):
            with captured():
                with self.assertRaises(bridge.APIError) as context:
                    instance.generate("mistral-5-0-nano", "prompt", "low")
        self.assertEqual(context.exception.status, 502)
        self.assertEqual(context.exception.code, "tool_attempt")
        self.assertEqual(str(context.exception), "Vibe attempted a disabled tool")
        self.assertEqual(worker.calls, 1)

    def test_error_payload_includes_code_and_request_id(self):
        replies = []
        handler = object.__new__(bridge.Handler)
        handler.reply = lambda value, status=200: replies.append((status, value))

        def fail():
            raise bridge.APIError(502, "Vibe did not complete the prompt",
                                  code="empty_assistant_text")

        handler.route = fail
        handler.do_GET()
        status, payload = replies[0]
        self.assertEqual(status, 502)
        self.assertEqual(payload["error"]["type"], "bridge_error")
        self.assertEqual(payload["error"]["code"], "empty_assistant_text")
        self.assertEqual(payload["error"]["message"], "Vibe did not complete the prompt")
        self.assertEqual(payload["error"]["request_id"], bridge.REQUEST_STATE.request_id)


if __name__ == "__main__":
    unittest.main(verbosity=2)
