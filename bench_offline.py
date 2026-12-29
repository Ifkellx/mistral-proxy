"""Run from the candidate checkout: python bench_offline.py PATH_TO_CHECKOUT clients [plain|schema]."""
import concurrent.futures
import http.client
import json
import math
import os
from pathlib import Path
import signal
import statistics
import subprocess
import sys
import tempfile
import threading
import time

HYBRID = os.environ.get("LAB_REAL_SESSIONS") == "1"
MODEL = "mistral-large-4-0" if HYBRID else "mistral-5-0-nano"


def install_local_turns(app, bridge):
    """Use real session RPCs, substituting events before turn/start can reach Vibe."""
    bridge.CONFIG = bridge.CONFIG.replace(app.MODEL, MODEL)
    app.MODEL = MODEL
    original = app.Transport.call
    lock = threading.Lock()
    active = 0

    def call(worker, method, params, update=None):
        nonlocal active
        if method != "turn/start":
            return original(worker, method, params, update)
        sid = params["sessionId"]
        marker = params["message"][0]["text"].split("marker-")[1].split(" ")[0]
        with lock:
            active += 1
            with (Path(os.environ["LAB"]) / "counts").open("a") as log:
                print(active, file=log)
        try:
            time.sleep(float(os.environ.get("LAB_TURN_MS", "50")) / 1000)
            text = json.dumps({"key0": marker})
            entry = dict(id="answer", role="assistant", content=[dict(type="text", text=text)])
            for name, data in [("history/entryAdded", {"entry": entry}),
                               ("turn/completed", {"turn": {"status": "completed"}})]:
                event = dict(method=name, params=dict(sessionId=sid, **data))
                worker.updates[sid].put(event, len(json.dumps(event)))
            return {}
        finally:
            with lock:
                active -= 1

    app.Transport.call = call


def simulate():
    lock = threading.Lock()
    active = opening = 0
    start_delay = float(os.environ.get("LAB_START_MS", "0")) / 1000
    turn_delay = float(os.environ.get("LAB_TURN_MS", "50")) / 1000
    setup_capacity = threading.Semaphore(int(os.environ.get("LAB_START_CAPACITY", "16")))

    def started(channel, rpc_id):
        nonlocal opening
        with setup_capacity:
            time.sleep(start_delay)
        with lock:
            opening -= 1
        send(channel, dict(id=rpc_id, result=dict(sessionId=channel)))

    def send(channel, message):
        with lock:
            print(json.dumps(dict(channelId=channel, message=message)), flush=True)

    def finish(channel, text):
        nonlocal active
        time.sleep(turn_delay)
        with lock:
            active -= 1
        def event(method, **params):
            send(channel, dict(method=method, params=dict(sessionId=channel, **params)))
        event("history/entryAdded", entry=dict(id="e", role="assistant",
                                              content=[dict(type="text", text=text[:-1])]))
        event("history/entryUpdated", entryId="e",
              patch=[dict(op="append", path="/content/0/text", value=text[-1])])
        event("turn/completed", turn=dict(status="completed", stopReason="end_turn"))

    for line in sys.stdin:
        envelope = json.loads(line)
        channel = envelope["channelId"]
        msg = envelope["message"] or {}
        if "id" not in msg:
            continue
        method = msg["method"]
        result = {}
        if method == "session/start":
            if start_delay:
                with lock:
                    opening += 1
                    with open(Path(os.environ["LAB"]) / "opening", "a") as log:
                        print(opening, file=log)
                threading.Thread(target=started, args=(channel, msg["id"])).start()
                continue
            result = dict(sessionId=channel)
        elif method == "runtime/read":
            model = dict(alias=MODEL, displayName="mock", thinking="low", thinkingLevels=["low"])
            result = dict(runtime=dict(config=dict(activeModel=model, models=[model])))
        if method == "session/stop" and channel == "2" and os.environ.get("LAB_SLOW_STOP"):
            threading.Timer(3.5, send, args=(channel, dict(id=msg["id"], result=result))).start()
            continue
        delay = float(os.environ.get("LAB_CLOSE_MS", "0")) / 1000
        if method == "session/stop" and delay:
            threading.Timer(delay, send, args=(channel, dict(id=msg["id"], result=result))).start()
            continue
        send(channel, dict(id=msg["id"], result=result))
        if method == "turn/start":
            prompt = msg["params"]["message"][0]["text"]
            marker = prompt.split("marker-")[1].split(" ")[0]
            with lock:
                active += 1
                print(active, file=counts, flush=True)
            threading.Thread(target=finish, args=(channel, json.dumps({"key0": marker}))).start()


def server():
    import socket
    import dotenv
    from types import SimpleNamespace
    root = Path(sys.argv[2])
    sys.path.insert(0, str(root.resolve()))
    original = Path.read_text
    Path.read_text = lambda path, *a, **kw: ("offline" if str(path) == "/run/secrets/bridge.token"
                                            else original(path, *a, **kw))
    dotenv.dotenv_values = lambda *a, **kw: {"MISTRAL_API_KEY": "offline"}
    import app_server
    import bridge

    if HYBRID:
        install_local_turns(app_server, bridge)

    def dummy_socket(path, handler):
        Path(path).touch()
        return SimpleNamespace(serve_forever=lambda: None, shutdown=lambda: None, server_close=lambda: None)

    # The last worker can exit immediately after flushing a channel close.
    # Observe that write in the proxy, before the simulator is terminated.
    wire = app_server.AppServer.wire

    def observed_wire(self, channel, frame, opened=None):
        wire(self, channel, frame, opened)
        if frame is None and threading.current_thread().name != "standby":
            with open(Path(os.environ["LAB"])/"closed", "a") as closed:
                closed.write(channel + "\n")

    app_server.AppServer.wire = observed_wire
    app_server.AgentSocketServer = dummy_socket
    bridge.RUNTIME = Path(os.environ["LAB"])
    bridge.BOOTSTRAP_CACHE = bridge.RUNTIME / "cache"
    bridge.ACP = app_server.AppServer
    bridge.parse_input = app_server.parse_native_system
    bind = socket.socket.bind

    def local(sock, address):
        if isinstance(address, tuple):
            address = ("127.0.0.1", 0)
        bind(sock, address)

    listen = socket.socket.listen

    def ready(sock, *args):
        listen(sock, *args)
        if sock.family == socket.AF_INET:
            print(sock.getsockname()[1], flush=True)

    socket.socket.bind = local
    socket.socket.listen = ready
    bridge.serve()


def run():
    import psutil
    clients = int(sys.argv[2])
    kind = sys.argv[3] if len(sys.argv) > 3 else "schema"
    schema = {"type": "object", "properties": {f"key{i}": {"type": "string"} for i in range(10)}}
    with tempfile.TemporaryDirectory() as lab:
        fake = Path(lab) / "vibe-app-server"
        import shlex
        fake.write_text("#!/bin/sh\nexec " + shlex.join([sys.executable, str(Path(__file__).resolve()), "fake"]) + "\n")
        if HYBRID:
            child = Path(__file__).resolve().with_name("bench_sessions.py")
            fake.write_text("#!/bin/sh\nexec " + shlex.join([sys.executable, str(child), "--child"])
                            + ' "$@"\n')
        fake.chmod(0o700)
        env = dict(LAB_SLOW_STOP=os.environ.get("LAB_SLOW_STOP", ""), PATH=lab, LAB=lab, VIBE_BRIDGE_MAX_ACTIVE="12", VIBE_BRIDGE_MAX_WAITING="24",
                   VIBE_BRIDGE_MAX_TURNS="100", VIBE_BRIDGE_QUEUE_WAIT="75", VIBE_BRIDGE_PREWARM="0")
        if HYBRID:
            env.update(LAB_REAL_SESSIONS="1", LAB_CODE=str(Path(sys.argv[1]).resolve()),
                       HOME=lab, PYTHONDONTWRITEBYTECODE="1", PYTHONNODEBUGRANGES="1",
                       HTTPS_PROXY="http://127.0.0.1:1", HTTP_PROXY="http://127.0.0.1:1")
        for key in ("LAB_START_MS", "LAB_TURN_MS", "LAB_START_CAPACITY", "LAB_CLOSE_MS",
                    "VIBE_BRIDGE_MAX_TURNS", "VIBE_BRIDGE_ROLLING_LEAD",
                    "VIBE_BRIDGE_ADAPTIVE",
                    "VIBE_BRIDGE_PIN_DEFAULT", "VIBE_BRIDGE_WORKER_GC",
                    "VIBE_BRIDGE_MAX_ACTIVE", "VIBE_BRIDGE_MAX_OPENING", "VIBE_BRIDGE_TRACE_PHASES"):
            if key in os.environ:
                env[key] = os.environ[key]
        # Hold total admission fixed at 36 across different execution limits.
        env["VIBE_BRIDGE_MAX_WAITING"] = str(36 - int(env["VIBE_BRIDGE_MAX_ACTIVE"]))
        if env.get("VIBE_BRIDGE_TRACE_PHASES") == "1":
            env["PYTHONUNBUFFERED"] = "1"

        proc = subprocess.Popen([sys.executable, __file__, "serve", sys.argv[1]], env=env,
                                stdout=subprocess.PIPE, text=True)
        p = psutil.Process(proc.pid)
        try:
            port = int(proc.stdout.readline())
            def discard_logs():
                for line in proc.stdout:
                    if (os.environ.get("VIBE_BRIDGE_TRACE_PHASES") == "1" or
                            any(e in line for e in ("worker_retire", "standby_"))):
                        print(line.strip(), file=sys.stderr)
                    elif os.environ.get("LAB_SLOW_STOP") and any(
                            event in line for event in ("worker_retire", "session_cleanup")):
                        print(line.strip(), file=sys.stderr)
            threading.Thread(target=discard_logs, daemon=True).start()

            def request(i):
                data = dict(model=MODEL, input=f"marker-{i} " + "x"*1024)
                if kind == "schema":
                    data["text"] = dict(format=dict(type="json_schema", schema=schema))
                c = http.client.HTTPConnection("127.0.0.1", port, timeout=90 if HYBRID else 10)
                t = time.monotonic()
                c.request("POST", "/v1/responses", json.dumps(data), {"Authorization":"Bearer offline"})
                r = c.getresponse()
                payload = json.loads(r.read())
                c.close()
                assert r.status == 200, payload
                assert json.loads(payload["output"][0]["content"][0]["text"]) == {"key0": str(i)}
                return 1000*(time.monotonic()-t)

            def measured(i):
                try:
                    return request(i)
                except (OSError, http.client.HTTPException):
                    return None

            def wait_for_cleanup(count):
                closed = Path(lab)/"closed"
                end = time.monotonic() + 15
                while not closed.exists() or len(closed.read_text().splitlines()) < count:
                    if time.monotonic() > end:
                        raise TimeoutError("missing channel close")
                    time.sleep(.005)

            warm_ms = request(-1)
            wait_for_cleanup(1)
            rss = [p.memory_info().rss]
            done = threading.Event()

            tree_peak = 0
            totals = []
            child_times = {}
            def sample():
                nonlocal tree_peak
                while not done.wait(.05):
                    rss.append(p.memory_info().rss)
                    total = rss[-1]
                    for child in p.children():
                        try:
                            total += child.memory_info().rss
                            child_times[child.pid] = sum(child.cpu_times()[:2])
                        except psutil.NoSuchProcess:
                            pass
                    tree_peak = max(tree_peak, total)
                    totals.append(total)

            monitor = threading.Thread(target=sample)
            monitor.start()
            try:
                cpu = sum(p.cpu_times()[:2])
                start = time.monotonic()
                with concurrent.futures.ThreadPoolExecutor(clients) as pool:
                    samples = list(pool.map(measured, range(int(os.environ.get("LAB_COUNT", "96")))))
                    lat = sorted(v for v in samples if v is not None)
                elapsed = time.monotonic()-start
                wait_for_cleanup(1 + len(lat))
                drained = time.monotonic()-start
                cpu = sum(p.cpu_times()[:2])-cpu
            finally:
                done.set()
                monitor.join()
            peak = max(map(int, (Path(lab)/"counts").read_text().split()))
            opening_file = Path(lab)/"opening"
            extra = []
            if opening_file.exists():
                observed = max(map(int, opening_file.read_text().split()))
                if "VIBE_BRIDGE_MAX_OPENING" in env:
                    assert observed <= int(env["VIBE_BRIDGE_MAX_OPENING"])
                extra = [observed]
            assert peak <= int(env["VIBE_BRIDGE_MAX_ACTIVE"])
            if os.environ.get("LAB_JSON"):
                print(json.dumps(dict(root=sys.argv[1], warm_request_ms=round(warm_ms, 2), clients=clients, ok=len(lat), errors=samples.count(None),
                    rps=round(len(lat)/elapsed, 3), wall_s=round(elapsed, 3),
                    bridge_cpu_s=round(cpu, 3), child_cpu_s_including_warmup=round(sum(child_times.values()), 3),
                    mean_tree_rss_mib=round(statistics.mean(totals)/2**20, 2) if totals else None,
                    peak_tree_rss_mib=round(tree_peak/2**20, 2),
                    **{f"p{q}_ms":round(lat[math.ceil(q/100*len(lat))-1], 2) for q in (50,90,95,99,100)})))
                return
            print(sys.argv[1], "sessions-" + kind if HYBRID else kind, clients, peak, samples.count(None), *[round(v, 2) for v in (
                max(rss)/2**20, cpu*1000/len(lat), len(lat)/elapsed,
                statistics.median(lat), lat[math.ceil(.95*len(lat))-1], elapsed*1000, drained*1000)], *extra, flush=True)
        finally:
            for child in p.children():
                try:
                    child.send_signal(signal.SIGTERM)
                except psutil.NoSuchProcess:
                    pass
            proc.terminate()
            proc.wait(timeout=5)


if __name__ == "__main__":
    if sys.argv[1] == "fake":
        with open(Path(os.environ["LAB"])/"counts", "a") as counts:
            simulate()
    elif sys.argv[1] == "serve":
        server()
    else:
        run()
