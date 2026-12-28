"""Offline regression tests. No credentials, network provider, or Vibe installation required."""
import asyncio
from contextlib import contextmanager, ExitStack
from concurrent.futures import ThreadPoolExecutor
import json
import threading
import time
import unittest
from unittest.mock import patch, Mock

from test_empty_retry import bridge, app_server, FakeWorker, captured


class PerformanceTests(unittest.TestCase):
    def setUp(self):
        bridge.REQUEST_STATE.__dict__.clear()

    def tearDown(self):
        bridge.REQUEST_STATE.__dict__.clear()

    def test_prewarm_trace_is_scoped(self):
        instance = bridge.Bridge()
        def models():
            bridge.phase("initialize", time.monotonic())
            return {"model": {}}
        with patch.object(instance, "models", models), captured() as log:
            instance.prewarm()
        event = json.loads(log.getvalue())
        self.assertTrue(event["ok"])
        self.assertIn("initialize", event["phases_ms"])
        self.assertFalse(hasattr(bridge.REQUEST_STATE, "phases"))

    def test_drain_and_restart(self):
        instance = bridge.Bridge()
        stopped = threading.Event()
        entered = threading.Event()
        old = instance.acp = FakeWorker([])
        old.retiring = threading.Event()
        old.stop = stopped.set
        fresh = FakeWorker([])
        fresh.retiring = threading.Event()
        with patch.object(bridge, "ACP", return_value=fresh), captured(), ThreadPoolExecutor(1) as pool:
            def borrow():
                entered.set()
                with instance.worker() as worker:
                    return worker
            with instance.worker():
                instance.turns = bridge.MAX_TURNS
                future = pool.submit(borrow)
                self.assertTrue(entered.wait(1))
                self.assertFalse(future.done())
                self.assertFalse(stopped.is_set())
            self.assertIs(future.result(2), fresh)
            self.assertTrue(stopped.is_set())
            self.assertEqual(instance.leases, 0)

    def test_failed_start_allows_recovery(self):
        instance = bridge.Bridge()
        with patch.object(bridge, "ACP", side_effect=RuntimeError):
            with self.assertRaises(RuntimeError), instance.worker():
                pass
        self.assertFalse(instance.transition)

    def test_queue_overflow_is_local_and_releases_budget(self):
        a, b = app_server.TurnEvents(), app_server.TurnEvents()
        with patch.object(app_server.TurnEvents, "GLOBAL", 10):
            a.put("one", 7)
            b.put("two", 5)
            with self.assertRaises(bridge.APIError):
                b.get()
            self.assertEqual(a.get(), "one")
            a.put("late", 3)
            a.close()
            b.close()
            self.assertEqual(app_server.TurnEvents.queued, 0)

    def test_append_then_replace_and_copy(self):
        e = {"content": [{"text": "a"}, {"text": ""}]}
        batch = app_server.TextAppends()
        batch.patch(e, [{"op": "append", "path": "/content/0/text", "value": "b"},
                        {"op": "copy", "from": "/content/0/text", "path": "/content/1/text"},
                        {"op": "replace", "path": "/content/0/text", "value": "c"},
                        {"op": "append", "path": "/content/0/text", "value": "d"}])
        batch.flush()
        self.assertEqual(e["content"], [{"text": "cd"}, {"text": "ab"}])

    def test_schema_cache_does_not_skip_validation(self):
        bridge._checked.cache_clear()
        schema = {"type": "integer"}
        for _ in range(2):
            bridge.check_schema(schema)
        self.assertEqual(bridge._checked.cache_info().hits, 1)
        self.assertEqual(bridge.validate_json("42", schema), "42")
        with self.assertRaises(bridge.APIError):
            bridge.validate_json('"no"', schema)
        with self.assertRaises(bridge.APIError):
            bridge.parse_input({"input": "q", "text": {"format": {
                "type": "json_schema", "schema": {"type": "bad"}}}}, True)

    def test_deadline_and_cancel_before_admission(self):
        for expired in (True, False):
            abort = threading.Event()
            if not expired:
                abort.set()
            started = time.monotonic() - (1000 if expired else 0)
            with self.assertRaises(bridge.APIError) as exc:
                bridge.process_request("/v1/models", None, "id", started, abort)
            self.assertEqual(exc.exception.status, 504 if expired else 499)
            self.assertFalse(vars(bridge.REQUEST_STATE))

    def test_quota_never_retries(self):
        instance = bridge.Bridge()
        worker = FakeWorker([])
        worker.retiring = threading.Event()
        instance.acp = worker
        with patch.object(worker, "call", side_effect=bridge.APIError(429, "quota")) as call:
            with self.assertRaises(bridge.APIError) as exc:
                instance.generate("mistral-5-0-nano", "test", "low")
            self.assertEqual(exc.exception.status, 429)
            call.assert_called_once()


class AdmissionAndMaintenanceTests(unittest.TestCase):
    def setUp(self):
        bridge.REQUEST_STATE.__dict__.clear()
        self.instance = bridge.Bridge()
        self.worker = object.__new__(app_server.AppServer)
        self.worker.retiring = threading.Event()
        self.worker.stop = Mock()
        self.instance.acp = self.worker
        self.instance.prewarm = Mock()
        for name, value in dict(RSS_SOFT=300, RSS_HARD=512, QUIET_SECONDS=30,
                                IDLE_SECONDS=600, PREWARM_ENABLED=True, MAX_TURNS=100).items():
            self.enterContext(patch.object(bridge, name, value))
        self.memory = self.enterContext(patch.object(bridge, "worker_rss_mib", return_value=320))
        self.enterContext(captured())

    def test_session_opening_is_independent_of_active_turns(self):
        self.instance.opening = bridge.OpeningGate(1)
        fake = FakeWorker([])
        fake.retiring = threading.Event()
        self.instance.acp = fake
        with ExitStack() as first:
            self.instance._open(first)
            self.assertEqual(self.instance.opening.active, 0)
            with ExitStack() as second:
                self.instance._open(second)
                self.assertEqual(self.instance.leases, 2)
        self.assertEqual(self.instance.leases, 0)

    def test_waiter_expiry_releases_ticket(self):
        gate = bridge.OpeningGate(1)
        with gate.acquire():
            with patch.object(bridge, "request_budget", side_effect=bridge.APIError(504, "expired")):
                with self.assertRaises(bridge.APIError), gate.acquire():
                    self.fail("expired waiter admitted")
        self.assertFalse(gate.waiters)
        self.assertEqual(gate.active, 0)

    def test_setup_failure_releases_slot_and_lease(self):
        self.worker.session = Mock(side_effect=RuntimeError("test error"))
        with self.assertRaises(RuntimeError), ExitStack() as stack:
            self.instance._open(stack)
        self.assertEqual(self.instance.opening.active, 0)
        self.assertEqual(self.instance.leases, 0)

    def test_idle_pressure_requires_two_readings_and_use(self):
        b = self.instance
        b.last_used -= 35
        b.maintain()
        b.maintain()
        self.worker.stop.assert_not_called()
        b.turns = 10
        b.catalog = {"old": {}}
        b.catalog_time = time.monotonic()
        self.memory.side_effect = [None, 301, 302]
        b.maintain()
        b.maintain()
        self.worker.stop.assert_not_called()
        b.maintain()
        self.worker.stop.assert_called_once()
        b.prewarm.assert_called_once()
        self.assertIsNone(b.cached_models())
        self.assertFalse(b.transition)

    def test_soft_pressure_never_interrupts_active_work(self):
        b = self.instance
        b.turns = 97
        with b.worker():
            b.maintain()
            b.maintain()
            self.assertFalse(self.worker.retiring.is_set())
        b.maintain()
        self.worker.stop.assert_not_called()

    def test_hard_pressure_drains_after_last_lease(self):
        b = self.instance
        self.memory.return_value = 520
        with b.worker():
            with b.worker():
                b.maintain()
                self.assertFalse(self.worker.retiring.is_set())
                b.maintain()
                self.assertEqual(self.worker.retire_trigger["reason"], "rss_hard")
            self.worker.stop.assert_not_called()
        self.worker.stop.assert_called_once()
        b.prewarm.assert_not_called()
        self.assertIsNone(b.acp)

    def test_near_limit_recycles_during_quiet_period(self):
        b = self.instance
        self.memory.return_value = None
        b.turns = 90
        b.maintain()
        self.worker.stop.assert_not_called()
        b.last_used -= 31
        b.maintain()
        self.worker.stop.assert_called_once()
        b.prewarm.assert_called_once()

    def test_idle_shutdown_does_not_prewarm(self):
        b = self.instance
        b.turns = 99
        b.last_used -= 601
        b.maintain()
        self.worker.stop.assert_called_once()
        b.prewarm.assert_not_called()

    def test_missing_procfs_is_safe(self):
        self.worker.process = Mock(pid=123)
        self.worker.process.poll.return_value = None
        with patch.object(bridge.Path, "read_text", side_effect=PermissionError):
            self.assertIsNone(self.memory_reader(self.worker))

    memory_reader = staticmethod(bridge.worker_rss_mib)


class CleanupTests(unittest.TestCase):
    def setUp(self):
        bridge.REQUEST_STATE.__dict__.clear()
        bridge.REQUEST_STATE.request_id = "req-cleanup"
        self.worker = object.__new__(app_server.AppServer)
        self.worker.state = threading.Lock()
        self.worker.failure = None
        self.worker.pending = {}
        self.worker.sequence = 0
        self.worker.retiring = threading.Event()

    def tearDown(self):
        bridge.REQUEST_STATE.__dict__.clear()

    def test_slow_confirmation_keeps_worker(self):
        def confirm(frame):
            self.worker.pending[frame["id"]].put({"result": {}})
        self.worker.send = confirm
        # Cleanup can outlive a client deadline. The RPC still has its own budget.
        bridge.REQUEST_STATE.deadline = 0
        with patch.object(bridge, "CLEANUP_TIMEOUT", 10), captured() as log, patch.object(
                time, "monotonic", side_effect=[0, 0, 3.5, 3.5]):
            self.worker.cleanup_session("session/stop", "private-id")
        event = json.loads(log.getvalue())
        self.assertEqual(event["status"], 200)
        self.assertEqual(event["elapsed_s"], 3.5)
        self.assertFalse(self.worker.retiring.is_set())
        self.assertNotIn("private-id", log.getvalue())
        self.assertFalse(self.worker.pending)

    def test_timeout_drains_with_correlated_reason(self):
        self.worker.send = lambda frame: None
        self.worker.stop = lambda: None
        instance = bridge.Bridge()
        instance.acp = self.worker
        with patch.object(bridge, "CLEANUP_TIMEOUT", .01), captured() as log, instance.worker():
            self.worker.cleanup_session("session/stop", "private-id")
        cleanup, retire = map(json.loads, log.getvalue().splitlines())
        self.assertEqual(cleanup["status"], 504)
        self.assertEqual(retire["reason"], "cleanup_timeout")
        self.assertEqual(retire["method"], "session/stop")
        self.assertEqual(retire["request_id"], "req-cleanup")
        self.assertIsNone(instance.acp)
        self.assertFalse(self.worker.pending)

    def test_rejected_cleanup_preserves_first_reason(self):
        with patch.object(self.worker, "call", side_effect=bridge.APIError(502, "rejected")), captured():
            self.worker.cleanup_session("session/stop", "private-id")
            self.worker.retire("transport_failure")
        self.assertTrue(self.worker.retiring.is_set())
        self.assertEqual(self.worker.retire_trigger["reason"], "cleanup_error")

    def test_other_rpc_timeout_keeps_its_own_reason(self):
        self.worker.send = lambda frame: None
        with patch.object(bridge, "request_budget", return_value=.01), self.assertRaises(bridge.APIError):
            self.worker.call("runtime/read", {})
        self.assertEqual(self.worker.retire_trigger["reason"], "rpc_timeout")
        self.assertEqual(self.worker.retire_trigger["method"], "runtime/read")


class HTTPTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.http = bridge.HTTP()
        self.server = await asyncio.start_server(self.http.handle, "127.0.0.1", 0)
        self.port = self.server.sockets[0].getsockname()[1]

    async def asyncTearDown(self):
        self.server.close()
        await self.server.wait_closed()
        self.http.pool.shutdown()

    async def send(self, method, path, payload=None, token="test-token"):
        reader, writer = await asyncio.open_connection("127.0.0.1", self.port)
        body = json.dumps(payload).encode() if payload is not None else b""
        writer.write((f"{method} {path} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {token}\r\n"
                      f"Content-Length: {len(body)}\r\n\r\n").encode() + body)
        raw = await asyncio.wait_for(reader.read(), 3)
        writer.close()
        await writer.wait_closed()
        return int(raw.split()[1]), json.loads(raw.split(b"\r\n\r\n", 1)[1])

    async def test_auth_and_cache_when_full(self):
        self.http.admitted = bridge.MAX_ACTIVE + bridge.MAX_WAITING
        with patch.object(bridge.BRIDGE, "cached_models", return_value={"m": {}}):
            self.assertEqual((await self.send("GET", "/v1/models", token="bad"))[0], 401)
            self.assertEqual((await self.send("GET", "/health"))[0], 200)
            self.assertEqual((await self.send("GET", "/v1/models"))[1]["data"][0]["id"], "m")
            self.assertEqual((await self.send("POST", "/v1/responses", {}))[0], 503)

    async def test_http_error_code_and_id(self):
        with patch.object(bridge.BRIDGE, "generate", side_effect=bridge.APIError(502, "empty", "empty_text")):
            status, result = await self.send("POST", "/v1/chat/completions", {
                "model":"m", "messages":[{"role":"user", "content":"hi"}]})
        self.assertEqual(status, 502)
        self.assertEqual(result["error"]["code"], "empty_text")
        self.assertTrue(result["error"]["request_id"])

    async def test_success_is_visible_before_close_but_slot_stays_reserved(self):
        closing = threading.Event()
        release = threading.Event()
        instance = bridge.Bridge()
        worker = FakeWorker([{"updates": [{"sessionUpdate": "agent_message_chunk",
                                           "content": {"text": "ok"}}],
                              "result": {"stopReason": "end_turn"}}])
        instance.acp = worker
        worker.retiring = threading.Event()
        original = worker.session

        @contextmanager
        def slow_session():
            with original() as session:
                yield session
            closing.set()
            release.wait(4)

        self.http.slots = asyncio.Semaphore(1)
        data = {"model": "mistral-5-0-nano", "input": "hi"}
        with patch.object(bridge, "BRIDGE", instance), patch.object(worker, "session", slow_session):
            try:
                status, payload = await self.send("POST", "/v1/responses", data)
                self.assertEqual(status, 200)
                self.assertEqual(payload["output"][0]["content"][0]["text"], "ok")
                self.assertTrue(await asyncio.to_thread(closing.wait, 1))
                self.assertTrue(self.http.slots.locked())
                self.assertEqual(self.http.admitted, 1)
                self.assertEqual(instance.leases, 1)
            finally:
                release.set()
            await asyncio.wait_for(self.http.slots.acquire(), 1)
            self.assertEqual(instance.leases, 0)
            self.assertEqual(self.http.admitted, 0)

    async def test_invalid_json_never_publishes_success(self):
        with patch.object(bridge.BRIDGE, "generate", return_value=("bad", {}, False)):
            status, result = await self.send("POST", "/v1/responses", {
                "model": "m", "input": "q", "text": {"format": {"type": "json_object"}}})
        self.assertEqual(status, 502)
        self.assertIn("error", result)

    async def test_queued_work_prevents_early_delivery(self):
        closing = threading.Event()
        release = threading.Event()

        def slow(path, raw, request_id, started, abort, publish):
            publish({"ok": True})
            closing.set()
            release.wait(3)
            return {"ok": True}

        with patch.object(bridge, "process_request", slow):
            self.http.admitted = bridge.MAX_ACTIVE
            request = asyncio.create_task(self.send("POST", "/v1/responses", {}))
            try:
                self.assertTrue(await asyncio.to_thread(closing.wait, 1))
                await asyncio.sleep(.2)
                self.assertFalse(request.done())
            finally:
                release.set()
            self.assertEqual((await request)[0], 200)
            self.assertEqual(self.http.admitted, bridge.MAX_ACTIVE)

    async def test_client_close_stops_waiting_task(self):
        observed = threading.Event()
        started = threading.Event()
        def work(path, raw, request_id, start, abort, publish):
            started.set()
            if abort.wait(2):
                observed.set()
            return {}
        with patch.object(bridge, "process_request", work):
            _, writer = await asyncio.open_connection("127.0.0.1", self.port)
            writer.write(b"GET /models HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer test-token\r\n\r\n")
            self.assertTrue(await asyncio.to_thread(started.wait, 1))
            writer.close()
            await writer.wait_closed()
            self.assertTrue(await asyncio.to_thread(observed.wait, 1))


if __name__ == "__main__":
    unittest.main()
