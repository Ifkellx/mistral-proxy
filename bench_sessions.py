"""Offline Vibe 3.2.7 session setup and cleanup. No turn or live account."""
import io
import json
import os
from pathlib import Path
import shlex
import statistics
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
from unittest.mock import patch

MODEL = "mistral-large-4-0"  # bundled fallback for the offline fixture


def adapter(root):
    sys.path.insert(0, str(root))
    original = Path.read_text

    def local(path, *args, **kwargs):
        if str(path) == "/run/secrets/bridge.token":
            return "offline"
        return original(path, *args, **kwargs)

    with patch.object(Path, "read_text", local), patch(
            "dotenv.dotenv_values", return_value={"MISTRAL_API_KEY": "fixture-local"}):
        import app_server
        import bridge
    return app_server, bridge


def no_network(event, args):
    if event in {"socket.connect", "socket.getaddrinfo", "socket.sendto"}:
        raise PermissionError("Offline session benchmark")


def child():
    # Only replace the Unix socket exchange in this disposable process.
    # Use the actual sandbox handler and the original stdin/stdout framing.
    sys.addaudithook(no_network)
    from vibe.app_server import _agent_socket, stdio
    app, _ = adapter(os.environ["LAB_CODE"])

    async def exchange(path, line):
        handler = object.__new__(app.Sandbox)
        handler.server = SimpleNamespace(workspace=Path.cwd())
        handler.rfile = io.BytesIO(line)
        handler.wfile = io.BytesIO()
        handler.handle()
        return handler.wfile.getvalue()

    with patch.object(_agent_socket, "_exchange", exchange):
        stdio.main(sys.argv[2:])


def run(root, sizes):
    import psutil
    app, bridge = adapter(root)
    bridge.CONFIG = bridge.CONFIG.replace(app.MODEL, MODEL)
    app.MODEL = MODEL
    drift = os.environ.get("LAB_DRIFT") == "1"
    if drift:
        original_config = app.worker_config
        app.worker_config = lambda: original_config().replace('thinking = "low"', 'thinking = "high"')

    def dummy_socket(path, handler):
        Path(path).touch()
        return SimpleNamespace(serve_forever=lambda: None, shutdown=lambda: None,
                               server_close=lambda: None)

    app.AgentSocketServer = dummy_socket
    with tempfile.TemporaryDirectory() as directory:
        bridge.RUNTIME = Path(directory)
        bridge.BOOTSTRAP_CACHE = bridge.RUNTIME / "cache"
        env = dict(HOME=directory, PATH=directory + ":/usr/bin", LAB_CODE=str(root),
                   PYTHONDONTWRITEBYTECODE="1", PYTHONNODEBUGRANGES="1",
                   HTTPS_PROXY="http://127.0.0.1:1", HTTP_PROXY="http://127.0.0.1:1")
        if "VIBE_BRIDGE_WORKER_GC" in os.environ:
            env["VIBE_BRIDGE_WORKER_GC"] = os.environ["VIBE_BRIDGE_WORKER_GC"]
        exe = bridge.RUNTIME / "vibe-app-server"
        command = shlex.join([sys.executable, str(Path(__file__).resolve()), "--child"])
        exe.write_text('#!/bin/sh\nexec ' + command + ' "$@"\n')
        exe.chmod(0o700)
        with patch.dict(os.environ, env, clear=True):
            launch = time.perf_counter()
            worker = app.AppServer()
            spawn_ms = round((time.perf_counter() - launch) * 1000, 2)
        proc = psutil.Process(worker.process.pid)

        def session(index):
            bridge.REQUEST_STATE.phases = {}
            bridge.REQUEST_STATE.model = MODEL
            start = time.perf_counter()
            with worker.session() as (sid, options):
                assert options["model"]["currentValue"] == MODEL
                assert options["thinking"]["currentValue"] == "low"
                ready = time.perf_counter()
            return (ready-start)*1000, bridge.REQUEST_STATE.phases, sid

        def cpu():
            return sum(proc.cpu_times()[:2])

        def rss():
            return round(proc.memory_info().rss/2**20, 2)

        try:
            warm = session(0)
            startup = dict(spawn_ms=spawn_ms, through_close_ms=round((time.perf_counter()-launch)*1000, 2),
                           child_cpu_s=round(cpu(), 3), child_rss_mib=rss())
            if drift:
                assert "config/model/write" in warm[1] and not worker.use_default.is_set()
            seen = {warm[2]}
            time.sleep(1)
            print(json.dumps(dict(warm_ms=round(warm[0], 2), startup=startup, rss=rss(), phases=warm[1])), flush=True)
            for n in sizes:
                start, initial = time.perf_counter(), cpu()
                with ThreadPoolExecutor(n) as pool:
                    rows = list(pool.map(session, range(n)))
                elapsed = time.perf_counter() - start
                ids = {row[2] for row in rows}
                assert len(ids) == n and not ids.intersection(seen)
                seen.update(ids)
                assert not worker.retiring.is_set()
                data = dict(n=n, wall=round(elapsed, 3), cpu=round(cpu()-initial, 3), rss=rss(),
                            ready_ms=round(statistics.median(r[0] for r in rows), 2),
                            phases={k: round(statistics.median(r[1][k] for r in rows), 2)
                                    for k in rows[0][1]})
                print(json.dumps(data), flush=True)
            time.sleep(1)
            print(json.dumps(dict(final_rss=rss(), sessions=len(seen))), flush=True)
        finally:
            worker.stop()


if __name__ == "__main__":
    if sys.argv[1] == "--child":
        child()
    else:
        run(Path(sys.argv[1]).resolve(), list(map(int, sys.argv[2:] or [1, 4, 12])))
