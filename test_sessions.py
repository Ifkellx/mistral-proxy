"""P3 model selection, isolation and protocol regression tests."""
import threading
import tomllib
import unittest
from unittest.mock import patch

from test_empty_retry import app_server as app, bridge, captured


class SelectionTests(unittest.TestCase):
    def setUp(self):
        bridge.REQUEST_STATE.__dict__.clear()
        self.addCleanup(bridge.REQUEST_STATE.__dict__.clear)
        self.worker = object.__new__(app.AppServer)
        self.worker.failure = None
        self.worker.workspace = "/empty"
        self.worker.use_default = threading.Event()
        self.worker.use_default.set()
        self.worker.retiring = threading.Event()
        self.calls = []
        self.reads = []
        self.ready = True
        self.write = {}
        self.enterContext(captured())
        self.enterContext(patch.object(app.Transport, "call", self.rpc))

    def rpc(self, method, params, update=None):
        self.calls.append((method, params))
        if method == "session/start":
            return {"sessionId": "unique"}
        if method == "session/ready/wait":
            return {"ready": self.ready}
        if method == "runtime/read":
            return self.reads.pop(0)
        if method == "config/model/write":
            if isinstance(self.write, Exception):
                raise self.write
            return self.write
        if method == "session/stop":
            return {}
        self.fail(method)

    @staticmethod
    def runtime(alias=app.MODEL, effort="low", unavailable=False):
        return {"runtime": {"config": {
            "activeModel": {"alias": alias, "thinking": effort},
            "models": [{"alias": app.MODEL, "displayName": "Nano", "missingApiKey": unavailable},
                       {"alias": "other", "displayName": "Other"}],
        }}}

    def test_pinned_default_uses_no_write_and_no_tool_access(self):
        self.reads = [self.runtime()]
        with self.worker.open_session() as (sid, options):
            self.assertEqual(sid, "unique")
            self.assertEqual(options["model"]["currentValue"], app.MODEL)
            self.assertEqual(options["thinking"]["currentValue"], "low")
        self.assertEqual([m for m, _ in self.calls],
                         ["session/start", "session/ready/wait", "runtime/read", "session/stop"])
        start = self.calls[0][1]
        self.assertTrue(start["sessionOnly"])
        self.assertNotIn("model", start)
        self.assertNotIn("reasoningEffort", start)
        self.assertEqual(start["agentConfig"]["disabledTools"], ["*"])
        self.assertFalse(start["agentConfig"]["autoApprove"])

    def test_nondefault_model_and_effort_are_explicit(self):
        for model, effort in (("other", None), (app.MODEL, "high")):
            self.calls.clear()
            bridge.REQUEST_STATE.model = model
            bridge.REQUEST_STATE.effort = effort
            self.reads = [self.runtime(model, effort)]
            with self.worker.open_session():
                pass
            self.assertEqual(self.calls[0][1]["model"], model)
            self.assertEqual(self.calls[0][1].get("reasoningEffort"), effort)

    def test_drift_is_repaired_once_and_then_uses_explicit_selection(self):
        self.reads = [self.runtime("other"), self.runtime(), self.runtime()]
        with self.worker.open_session():
            pass
        self.assertFalse(self.worker.use_default.is_set())
        self.assertEqual(self.calls[3], ("config/model/write", {
            "sessionId": "unique", "modelAlias": app.MODEL,
            "reasoningEffort": "low", "sessionOnly": True}))
        self.assertEqual(self.calls[4][0], "runtime/read")
        self.calls.clear()
        with self.worker.open_session():
            pass
        self.assertEqual(self.calls[0][1]["model"], app.MODEL)

    def test_quota_error_is_not_retried(self):
        self.reads = [self.runtime(effort="high")]
        self.write = bridge.APIError(429, "quota")
        with self.assertRaises(bridge.APIError) as err, self.worker.open_session():
            self.fail("admitted")
        self.assertEqual(err.exception.status, 429)
        self.assertEqual([x[0] for x in self.calls].count("config/model/write"), 1)
        self.assertEqual(self.calls[-1][0], "session/stop")

    def test_mismatch_after_write_fails_closed(self):
        self.reads = [self.runtime("other"), self.runtime("other")]
        with self.assertRaises(bridge.APIError), self.worker.open_session():
            self.fail("admitted")
        self.assertEqual(self.calls[-1][0], "session/stop")

    def test_rejected_write_fails_closed(self):
        self.reads = [self.runtime(effort="high")]
        self.write = {"rejected": True}
        with self.assertRaises(bridge.APIError), self.worker.open_session():
            self.fail("admitted")
        self.assertEqual(self.calls[-1][0], "session/stop")

    def test_unavailable_model_never_attempts_write(self):
        self.reads = [self.runtime(unavailable=True)]
        with self.assertRaises(bridge.APIError) as err, self.worker.open_session():
            self.fail("admitted")
        self.assertEqual(err.exception.status, 404)
        self.assertNotIn("config/model/write", [x[0] for x in self.calls])

    def test_not_ready_never_prompts(self):
        self.ready = False
        with self.assertRaises(bridge.APIError), self.worker.open_session():
            self.fail("admitted")
        self.assertEqual(self.calls[-1][0], "session/stop")

    def test_config_and_switches(self):
        with patch.object(app, "PIN_DEFAULT", True):
            config = tomllib.loads(app.worker_config())
            self.assertNotIn("session_logging", config)
            self.assertEqual(config["models"][app.MODEL], {"thinking":"low"})
            self.assertTrue(config["enable_model_catalog"])
            self.assertEqual(config["disabled_tools"], ["*"])
        with patch.object(app, "PIN_DEFAULT", False):
            self.assertEqual(app.worker_config(), bridge.CONFIG + "include_project_context = false\n")
            self.worker.use_default.clear()
            self.reads = [self.runtime()]
            with self.worker.open_session():
                pass
            start = self.calls[0][1]
            self.assertEqual(start["historyLimit"], 4)
            self.assertEqual(start["model"], app.MODEL)
            self.assertNotIn("todoPlan", start["agentConfig"])
