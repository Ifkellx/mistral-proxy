"""Offline Vibe --multiplex initialize benchmark, no session or inference."""
import json
import os
from pathlib import Path
import selectors
import subprocess
import sys
import tempfile
import time

import psutil


def measure(venv):
    root = Path(venv).resolve()
    with tempfile.TemporaryDirectory() as home:
        env = dict(PATH=str(root / "bin") + ":/usr/bin", HOME=home, VIBE_HOME=home,
                   PYTHONDONTWRITEBYTECODE="1", MALLOC_ARENA_MAX="2",
                   HTTPS_PROXY="http://127.0.0.1:1", HTTP_PROXY="http://127.0.0.1:1")
        start = time.monotonic()
        # Invoke through the chosen interpreter even for a copied virtualenv.
        proc = subprocess.Popen([root/"bin/python", root/"bin/vibe-app-server",
                                 "--multiplex", "--disable-external-monitoring"],
                                cwd=home, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE)
        try:
            msg = {"channelId":"1", "open":{"runId":"1"*32,"agentSocket":home+"/unused.sock"},
                   "message":{"jsonrpc":"2.0", "id":1, "method":"initialize",
                              "params":{"clientInfo":{"name":"Local Vibe HTTP adapter","version":"0.1"},
                                        "capabilities":{}}}}
            proc.stdin.write((json.dumps(msg)+"\n").encode())
            proc.stdin.flush()
            with selectors.DefaultSelector() as sel:
                sel.register(proc.stdout, selectors.EVENT_READ)
                if not sel.select(60):
                    raise TimeoutError("initialize")
            reply = json.loads(proc.stdout.readline())
            assert reply["message"]["result"]["serverInfo"]["version"] == "3.2.7"
            elapsed = time.monotonic()-start
            time.sleep(1)
            worker = psutil.Process(proc.pid)
            print(venv, round(elapsed, 3), round(worker.memory_info().rss/2**20, 2),
                  round(sum(worker.cpu_times()[:2]), 3), flush=True)
        finally:
            proc.terminate()
            try:
                proc.communicate(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.communicate()


if __name__ == "__main__":
    for venv in sys.argv[1:]:
        measure(venv)
