"""Local stdio transport for the installed Vibe app server."""
import json
import base64
import zlib
import os
from collections import deque
from pathlib import Path
import queue
import re
import subprocess
import socketserver
import shlex
import uuid
import tempfile
import threading
import time
from contextlib import contextmanager

from jsonpatch import apply_patch
from jsonpointer import resolve_pointer
import bridge
from bridge import APIError

MODEL = "mistral-5-0-nano"
PIN_DEFAULT = os.environ.get("VIBE_BRIDGE_PIN_DEFAULT", "1") == "1"


def worker_config():
    config = bridge.CONFIG + "include_project_context = false\n"
    if PIN_DEFAULT:
        # Only a setting on a catalog model. No provider or entitlement data.
        config += f'models."{MODEL}".thinking = "low"\n'
    return config


DEFAULT_SYSTEM_PROMPT = "Answer the supplied request directly. Follow its language and requested output format. Do not use tools."
request_context = bridge.REQUEST_STATE
parse_original = bridge.parse_input

_SECRET_PATTERNS = (
    re.compile(r"(?i)\b(bearer\s+)[^\s\"']+"),
    re.compile(r"(?i)(\b(?:api[_-]?key|token|secret|password|authorization)\b\s*[:=]\s*)[^\s\"']+"),
)


def _redact_stderr(text):
    line = text.replace("\r", " ").strip()
    for pattern in _SECRET_PATTERNS:
        line = pattern.sub(r"\1<redacted>", line)
    return line[:400]


def _summarize_entry(entry):
    if not isinstance(entry, dict):
        return {"type": type(entry).__name__}
    content = entry.get("content")
    parts = []
    if isinstance(content, str):
        parts = [{"type": "str", "text_chars": len(content)}]
    elif isinstance(content, list):
        for part in content[:12]:
            if isinstance(part, dict):
                text = part.get("text")
                parts.append({"type": part.get("type"),
                              "text_chars": len(text) if isinstance(text, str) else None})
            else:
                parts.append({"type": type(part).__name__})
    elif content is not None:
        parts = [{"type": type(content).__name__}]
    outcome = entry.get("outcome")
    return {
        "role": entry.get("role"),
        "type": entry.get("type"),
        "outcome": outcome.get("type") if isinstance(outcome, dict) else outcome,
        "content": parts,
    }


def parse_native_system(payload, responses):
    request_context.system_prompt = DEFAULT_SYSTEM_PROMPT
    prompt, schema, effort = parse_original(payload, responses)
    if effort is not None and not isinstance(effort, str):
        raise APIError(400, "Invalid reasoning effort")
    request_context.model = payload["model"]
    request_context.effort = effort
    field = "input" if responses else "messages"
    items = payload[field]
    if isinstance(items, str):
        items = [{"role": "user", "content": items}]
    system = [bridge.content_text(payload["instructions"])] if responses and payload.get("instructions") else []
    start = 0
    while start < len(items) and items[start].get("role") in {"system", "developer"}:
        system.append(bridge.content_text(items[start]["content"]))
        start += 1
    history = items[start:]
    if not system or not any(part.strip() for part in system) or not history:
        return prompt, schema, effort
    # Keep ordered history in the original format when another instruction
    # appears mid-conversation. A native system message always precedes it.
    if any(item.get("role") in {"system", "developer"} for item in history):
        return prompt, schema, effort
    if len(history) == 1 and history[0]["role"] == "user":
        prompt = bridge.content_text(history[0]["content"])
        if schema is not None:
            prompt += "\nReturn only valid JSON conforming to this schema, without Markdown:\n" + json.dumps(schema, ensure_ascii=False)
    else:
        remaining = dict(payload, **{field:history})
        if responses:
            remaining.pop("instructions", None)
        prompt, _, _ = parse_original(remaining, responses)
    request_context.system_prompt = "\n\n".join(system)
    return prompt, schema, effort


Transport = bridge.ACP

def apply_history_patch(entry, operations):
    for op in operations:
        if op["op"] == "append":
            path = op["path"]
            op = {"op": "replace", "path": path, "value": resolve_pointer(entry,path) + op["value"]}
        apply_patch(entry,[op],in_place=True)


class TurnEvents:
    """Never block the shared reader on a slow session. Charge wire bytes."""
    PER_SESSION = 8 << 20
    GLOBAL = 32 << 20
    TURN_LIMIT = 32 << 20
    lock = threading.Lock()
    queued = 0

    def __init__(self):
        self.items = queue.SimpleQueue()
        self.size = self.total = 0
        self.failed = False

    def put(self, frame, size=None):
        if size is None:
            size = len(json.dumps(frame).encode())
        with self.lock:
            if self.failed:
                return
            if (self.size + size > self.PER_SESSION or self.total + size > self.TURN_LIMIT
                    or TurnEvents.queued + size > self.GLOBAL or self.items.qsize() >= 4096):
                self.failed = True
                self.items.put((APIError(502, "Session event budget exceeded"), 0))
                return
            self.size += size
            self.total += size
            TurnEvents.queued += size
            self.items.put((frame, size))

    def get(self, **kwargs):
        frame, size = self.items.get(**kwargs)
        with self.lock:
            self.size -= size
            TurnEvents.queued -= size
            if self.failed:
                raise APIError(502, "Session event budget exceeded")
        return frame

    def close(self):
        with self.lock:
            TurnEvents.queued -= self.size
            self.size = 0
            self.failed = True


class TextAppends:
    """Batch only consecutive string appends. Materialize before any JSON Patch."""
    def __init__(self):
        self.parts = []
        self.target = None

    def flush(self):
        if self.parts:
            self.target["text"] += "".join(self.parts)
            self.parts.clear()
            self.target = None

    def patch(self, entry, ops):
        for op in ops:
            if (op["op"] == "append" and isinstance(op.get("value"), str)
                    and re.fullmatch(r"/content/(0|[1-9][0-9]*)/text", op["path"])):
                part = entry["content"][int(op["path"].split("/")[2])]
                if isinstance(part.get("text"), str):
                    if self.target is not part:
                        self.flush()
                    self.target = part
                    self.parts.append(op["value"])
                    if len(self.parts) >= 4096:
                        self.flush()
                    continue
            self.flush()
            apply_history_patch(entry, [op])


class Sandbox(socketserver.StreamRequestHandler):
    def handle(self):
        message = json.loads(self.rfile.readline(200_000))
        method = message["method"]
        if method == "agent/initialize":
            result = {"protocolVersion": 2, "workspace": str(self.server.workspace), "python": "/usr/local/bin/python", "tools": []}
        elif method == "sandbox/readFile":
            result = {"contentBase64": None}
        elif method == "sandbox/execute":
            argv = shlex.split(message["params"]["command"])
            operation = argv[5] if len(argv)==8 and argv[:3]==["/usr/local/bin/python","-I","-c"] else ""
            replies = {"login-env": {"shell":"/bin/sh","captured":False}, "skills-scan":{"root":str(self.server.workspace),"present":[],"project":[]}}
            if operation == "skills-scan" and len(argv) == 8 and argv[6] == "--request-base64":
                try:
                    scan_request = json.loads(zlib.decompress(base64.urlsafe_b64decode(argv[7])))
                    replies["skills-scan"]["present"] = list(scan_request.get("digests", []))
                except Exception:
                    pass
            result = {"exitCode": 0, "stdout":json.dumps({"ok":True,"result":replies[operation]}), "stderr":""} if operation in replies else {"exitCode":1,"stdout":"","stderr":"Commands disabled"}
        else:
            result = {"error":{"message":"Tools disabled"}}
        self.wfile.write((json.dumps({"jsonrpc":"2.0","id":message["id"],"result":result})+"\n").encode())


class AgentSocketServer(socketserver.ThreadingUnixStreamServer):
    daemon_threads = True
    request_queue_size = 128


class AppServer(Transport):
    def __init__(self):
        self.directory = Path(tempfile.mkdtemp(prefix="acp-", dir=bridge.RUNTIME))
        self.workspace = self.directory / "empty"
        self.workspace.mkdir()
        (self.directory / "config.toml").write_text(worker_config())
        bridge.restore_bootstrap_cache(self.directory)
        self.state = threading.Lock()
        self.write_lock = threading.Lock()
        self.pending = {}
        self.updates = {}
        self.sequence = 0
        self.process = None
        self.channel = threading.local()
        self.channel_sequence = 0
        self.use_default = threading.Event()
        if PIN_DEFAULT:
            self.use_default.set()
        self.socket = None
        self.reader = None
        self.retiring = threading.Event()
        self.expected_stop = threading.Event()
        self.stderr_lines = deque(maxlen=40)
        self.failure = None
        try:
            env = dict(os.environ, VIBE_HOME=str(self.directory), MISTRAL_API_KEY=bridge.CREDENTIAL,
                       VIBE_CLI_OIDC_MIGRATION_ENABLED="false", VIBE_CLI_OIDC_MIGRATION_MODE="off",
                       MALLOC_ARENA_MAX="2")
            tuning = Path(__file__).resolve().parent / "runtime"
            if (env.get("VIBE_BRIDGE_WORKER_GC", "1") == "1"
                    and (tuning / "sitecustomize.py").is_file()):
                env["PYTHONPATH"] = os.pathsep.join(filter(None, (str(tuning), env.get("PYTHONPATH"))))
            self.socket_path = self.directory / "agent.sock"
            self.socket = AgentSocketServer(str(self.socket_path), Sandbox)
            self.socket.daemon_threads = True
            self.socket.workspace = self.workspace
            os.chmod(self.socket_path,0o600)
            threading.Thread(target=self.socket.serve_forever, daemon=True).start()
            self.process = subprocess.Popen(["vibe-app-server","--multiplex","--disable-external-monitoring"], cwd=self.workspace, env=env,
                      stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                      start_new_session=True)
            self.reader = threading.Thread(target=self.read_messages, daemon=True)
            self.reader.start()
            self.stderr_reader = threading.Thread(target=self.read_stderr, daemon=True)
            self.stderr_reader.start()
        except Exception:
            self.stop()
            raise

    def read_stderr(self):
        try:
            stream = self.process.stderr
            while True:
                raw = stream.readline(4096)
                if not raw:
                    break
                line = raw.decode("utf-8", "replace") if isinstance(raw, bytes) else str(raw)
                line = _redact_stderr(line)
                if line:
                    self.stderr_lines.append(line)
        except Exception:
            pass

    def stop(self):
        self.expected_stop.set()
        if self.socket:
            self.socket.shutdown()
            self.socket.server_close()
        super().stop()

    def wire(self, channel, frame, opened=None):
        envelope = {"channelId":channel,"message":frame}
        if opened:
            envelope["open"] = opened
        data = (json.dumps(envelope) + "\n").encode()
        with self.write_lock:
            self.process.stdin.write(data)
            self.process.stdin.flush()

    def send(self, frame):
        opened = getattr(self.channel,"opened",None)
        self.channel.opened = None
        self.wire(self.channel.id, {"jsonrpc":"2.0",**frame}, opened)

    def read_messages(self):
        try:
            while raw := self.process.stdout.readline(4_000_001):
                if len(raw)>4_000_000:
                    raise ValueError("large frame")
                envelope = json.loads(raw)
                frame = envelope.get("message")
                if frame is None:
                    continue
                method = frame.get("method")
                if method and "id" in frame:
                    self.wire(envelope["channelId"], {"jsonrpc":"2.0","id":frame["id"],"error":{"code":-32601,"message":"Client callbacks are disabled"}})
                    continue
                with self.state:
                    if method:
                        sid = (frame.get("params") or {}).get("sessionId")
                        if sid in self.updates and method in {
                            "history/entryAdded", "history/entryUpdated", "session/statsUpdated", "turn/completed"
                        }:
                            self.updates[sid].put(frame, len(raw))
                    elif inbox := self.pending.get(frame.get("id")):
                        inbox.put(frame)
            raise ValueError("closed stream")
        except Exception as error:
            if self.expected_stop.is_set():
                return
            print(json.dumps({"app_server_failure":type(error).__name__,
                              "exit": self.process.poll() if self.process else None}),flush=True)
            self.fail(APIError(502, "Vibe app server disconnected or sent an invalid frame"))

    @contextmanager
    def session(self):
        with self.state:
            self.channel_sequence += 1
            self.channel.id = str(self.channel_sequence)
        self.channel.opened = {"runId":uuid.uuid4().hex,"agentSocket":str(self.socket_path)}
        try:
            super().call("initialize", {"clientInfo":{"name":"Local Vibe HTTP adapter","version":"0.1"},"capabilities":{}})
            self.send({"method":"initialized","params":{}})
            with self.open_session() as session:
                yield session
        finally:
            if not self.failure:
                self.wire(self.channel.id,None)

    @contextmanager
    def open_session(self):
        model = getattr(request_context, "model", MODEL)
        effort = getattr(request_context, "effort", None)
        if effort is None and model == MODEL:
            effort = "low"
        use_default = model == MODEL and effort == "low" and self.use_default.is_set()
        if bridge.TRACE_PHASES:
            request_context.selection = "default" if use_default else "explicit"
        params = {
            "agentConfig": {"cwd":str(self.workspace), "headless":True, "disabledTools":["*"],
                            "maxTurns":1, "mcpServers":[], "autoApprove":False,
                            "systemPrompt":getattr(request_context, "system_prompt", DEFAULT_SYSTEM_PROMPT)},
            "sessionOnly": True, "historyLimit": 4,
        }
        if not use_default:
            params["model"] = model
            if effort is not None:
                params["reasoningEffort"] = effort
        result = super().call("session/start", params)
        state = result.get("state",{})
        sid = state.get("session",{}).get("id") or result.get("sessionId")
        if not sid:
            raise APIError(502, f"Unexpected Vibe session response fields: {list(result)} / {list(state)}")
        del result, state
        try:
            ready = super().call("session/ready/wait", {"sessionId":sid, "integrations":False})
            if ready.get("ready") is False:
                raise APIError(502, "Vibe session is not ready")
            choices, selected = self.read_selection(sid, model)
            if use_default and (selected.get("alias") != model or selected.get("thinking") != effort):
                # Only once in this session, before turn/start. Subsequent sessions
                # on this worker use the original explicit selection path.
                self.use_default.clear()
                if bridge.TRACE_PHASES:
                    request_context.selection = "fallback"
                print(json.dumps({"event": "model_default_mismatch",
                                  "request_id": getattr(request_context, "request_id", None)}), flush=True)
                applied = super().call("config/model/write", {
                    "sessionId": sid, "modelAlias": model, "reasoningEffort": effort,
                    "sessionOnly": True,
                })
                if applied.get("rejected") or applied.get("failures"):
                    raise APIError(502, "Vibe rejected session model selection")
                del applied
                choices, selected = self.read_selection(sid, model)
            if selected.get("alias") != model:
                raise APIError(502, "Vibe did not select the requested model")
            if effort is not None and selected.get("thinking") != effort:
                raise APIError(400, "Reasoning effort unavailable for this model")
            yield sid, {
                "mode": {"id": "mode", "currentValue": "ask"},
                "thinking": {"id": "thinking", "currentValue": selected.get("thinking")},
                "model": {"id": "model", "currentValue": model, "options": choices},
            }
        finally:
            self.cleanup_session("session/stop", sid)

    def read_selection(self, sid, model):
        # Retain only the catalog projection while waiting for the turn.
        runtime = super().call("runtime/read", {"sessionId":sid})
        config = runtime.get("runtime", {}).get("config", {})
        selected = config.get("activeModel") or {}
        choices = [
            {"value": item["alias"], "name": item["displayName"],
             "_meta": {"thinking_levels": item.get("thinkingLevels", [])}}
            for item in config.get("models", [])
            if not item.get("requires") and not item.get("missingApiKey")
        ]
        if model not in {item["value"] for item in choices}:
            raise APIError(404, "Model not in the Vibe catalog")
        return choices, {"alias": selected.get("alias"), "thinking": selected.get("thinking")}

    def select(self, sid, key, value, options):
        # session/start pins the request. Leave other models at their own default.
        if key == "thinking" and not getattr(request_context, "effort", None):
            return options
        if options[key]["currentValue"] != value:
            raise APIError(400, "Vibe did not apply the requested configuration")
        return options

    def call(self, method, params, update=None):
        if method != "session/prompt":
            return super().call(method, params, update)
        sid = params["sessionId"]
        bus = TurnEvents()
        appends = TextAppends()
        with self.state:
            self.updates[sid] = bus
        entries = {}
        stats = {}
        visible_at = None
        started = time.monotonic()
        event_counts = {}
        pending_events = []
        request_id = getattr(getattr(bridge, "REQUEST_STATE", None), "request_id", None)
        try:
            super().call("turn/start", {"sessionId":sid, "message":params["prompt"]})
            deadline = time.monotonic() + bridge.request_budget()
            while True:
                remaining = deadline-time.monotonic()
                if remaining <= 0:
                    raise queue.Empty
                frame = self.wait_event(bus, remaining)
                if isinstance(frame, APIError):
                    raise frame
                name, payload = frame["method"], frame["params"]
                event_counts[name] = event_counts.get(name, 0) + 1
                if name == "history/entryAdded":
                    appends.flush()
                    entry = payload["entry"]
                    if entry.get("role") == "assistant":
                        entries[entry["id"]] = entry
                    if entry.get("type") in {"tool_call", "toolCall", "callback", "effect"}:
                        update({"sessionUpdate": "tool_call"})
                elif name == "history/entryUpdated" and payload["entryId"] in entries:
                    entry = entries[payload["entryId"]]
                    appends.patch(entry, payload["patch"])
                elif name == "session/statsUpdated":
                    stats = payload["stats"]
                elif name == "turn/completed":
                    turn = payload["turn"]
                    if turn.get("error"):
                        details = str(turn["error"]).lower()
                        if any(term in details for term in ("429", "rate limit", "quota")):
                            raise APIError(429, "Vibe usage limit reached")
                        raise APIError(502, "Vibe reported a turn error")
                    if turn.get("status") != "completed":
                        raise APIError(502, "Vibe did not complete the turn")
                    pending_events = self._drain_pending_events(bus)
                    break
                if visible_at is None and name.startswith("history/"):
                    appends.flush()
                    if self.answer(entries):
                        visible_at = time.monotonic()-started
            appends.flush()
            text = self.answer(entries)
            if text:
                update({"sessionUpdate":"agent_message_chunk","content":{"text":text}})
            usage = {"inputTokens":stats.get("sessionPromptTokens",0),
                     "outputTokens":stats.get("sessionCompletionTokens",0),
                     "cachedReadTokens":stats.get("sessionCachedTokens",0)}
            if not text:
                self._log_empty_turn(request_id, turn, usage, stats, entries,
                                     event_counts, pending_events, started)
            print(json.dumps({"event":"direct_turn", "request_id":request_id,
                              "attempt":getattr(getattr(bridge, "REQUEST_STATE", None), "attempt", 1),
                              "start_monotonic":round(started,3), "turn_s":round(time.monotonic()-started,3),
                              "first_visible_s":round(visible_at,3) if visible_at is not None else None,
                              "output_tokens":usage["outputTokens"], "answer_chars":len(text),
                              "raw_stop_reason":turn.get("stopReason")}),flush=True)
            stop_reason = "max_tokens" if turn.get("stopReason") == "length" else "end_turn"
            return {"stopReason":stop_reason if text else "cancelled","usage":usage}
        except queue.Empty:
            self.retire("turn_timeout", "turn/start")
            raise APIError(504,"Vibe app server timed out") from None
        finally:
            with self.state:
                self.updates.pop(sid,None)
                bus.close()

    @staticmethod
    def _drain_pending_events(bus, limit=20):
        events = []
        while len(events) < limit:
            try:
                item = bus.get(block=False)
            except queue.Empty:
                break
            if isinstance(item, APIError):
                events.append({"kind": "error", "message": str(item)[:200]})
            elif isinstance(item, dict):
                frame = {"method": item.get("method")}
                params = item.get("params") if isinstance(item.get("params"), dict) else {}
                if frame["method"] == "history/entryAdded":
                    frame["entry"] = _summarize_entry(params.get("entry"))
                events.append(frame)
            else:
                events.append({"kind": type(item).__name__})
        return events

    def _log_empty_turn(self, request_id, turn, usage, stats, entries,
                        event_counts, pending_events, started):
        payload = {
            "event": "empty_turn",
            "request_id": request_id,
            "attempt": getattr(getattr(bridge, "REQUEST_STATE", None), "attempt", 1),
            "turn_status": turn.get("status"),
            "turn_stop_reason": turn.get("stopReason"),
            "turn_keys": sorted(turn.keys()),
            "turn_s": round(time.monotonic() - started, 3),
            "answer_chars": 0,
            "usage": usage,
            "stats": {key: stats.get(key) for key in (
                "sessionPromptTokens", "sessionCompletionTokens", "sessionCachedTokens")},
            "event_counts": event_counts,
            "entries": [_summarize_entry(entry) for entry in list(entries.values())[-12:]],
            "pending_events": pending_events,
            "stderr_tail": list(getattr(self, "stderr_lines", ()))[-12:],
        }
        if turn.get("error"):
            payload["turn_error"] = _redact_stderr(str(turn["error"]))
        print(json.dumps(payload, ensure_ascii=False), flush=True)

    def wait_event(self, bus, remaining):
        deadline=time.monotonic()+remaining
        while time.monotonic()<deadline:
            bridge.request_budget()
            if self.failure:
                raise self.failure
            try:
                return bus.get(timeout=min(.25,max(0,deadline-time.monotonic())))
            except queue.Empty:
                continue
        raise queue.Empty

    @staticmethod
    def answer(entries):
        return "".join(part.get("text","") for entry in entries.values() if entry.get("role")=="assistant"
                       and (entry.get("outcome") or {}).get("type")!="discarded"
                       for part in entry.get("content",[]) if part.get("type")=="text")


if __name__ == "__main__":
    bridge.ACP = AppServer
    bridge.parse_input = parse_native_system
    bridge.serve()
