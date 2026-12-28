"""Isolation checks for worker GC and the offline HTTP session fixture."""
import gc
import json
from pathlib import Path
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import bench_offline as lab


class RuntimeTests(unittest.TestCase):
    def test_worker_keeps_gc_enabled_and_old_thresholds(self):
        code = "import gc,json; print(json.dumps([gc.isenabled(),*gc.get_threshold()]))"
        before = gc.get_threshold()
        env = {"PYTHONPATH": str(Path(__file__).resolve().parent / "runtime"),
               "PYTHONDONTWRITEBYTECODE": "1"}
        result = subprocess.check_output([sys.executable, "-c", code], env=env)
        self.assertEqual(json.loads(result), [True, 12000, *before[1:]])
        self.assertEqual(gc.get_threshold(), before)

    def test_local_turn_never_reaches_transport(self):
        rpc = Mock(return_value={"ready": True})
        app = SimpleNamespace(Transport=SimpleNamespace(call=rpc), MODEL="original")
        bridge = SimpleNamespace(CONFIG="original")
        lab.install_local_turns(app, bridge)
        bus = Mock()
        worker = SimpleNamespace(updates={"only": bus})
        with tempfile.TemporaryDirectory() as directory, patch.dict(
                lab.os.environ, LAB=directory, LAB_TURN_MS="0"):
            app.Transport.call(worker, "turn/start", {
                "sessionId": "only", "message": [{"text": "marker-57 sample"}]})
        rpc.assert_not_called()
        events = [call.args[0] for call in bus.put.call_args_list]
        self.assertEqual([x["method"] for x in events], ["history/entryAdded", "turn/completed"])
        self.assertEqual(json.loads(events[0]["params"]["entry"]["content"][0]["text"]),
                         {"key0": "57"})
        self.assertTrue(app.Transport.call(worker, "session/ready/wait", {})["ready"])
        rpc.assert_called_once()
