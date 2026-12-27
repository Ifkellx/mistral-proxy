import json
import sys
from pathlib import Path
from urllib.request import Request, urlopen

mode = sys.argv[1]
token = Path("/run/secrets/bridge.token").read_text().strip()
base_url = "http://127.0.0.1:8080"

def request(path, payload=None):
    req = Request(base_url + path, None if payload is None else json.dumps(payload).encode(),
                  {"Authorization": "Bearer " + token, "Content-Type": "application/json"})
    with urlopen(req, timeout=200 if payload or path == "/v1/models" else 4) as response:
        return json.load(response)

if mode == "health":
    assert request("/health")["status"] == "ok"
elif mode == "models":
    for model in request("/v1/models")["data"]:
        print(model["id"], model["display_name"])
elif mode == "smoke":
    model = "mistral-5-0-nano"
    schema = {"type": "object", "properties": {"value": {"const": 7}}, "required": ["value"], "additionalProperties": False}
    chat = request("/v1/chat/completions", {
        "model": model, "messages": [{"role": "user", "content": "Return a JSON object with value equal to seven."}],
        "response_format": {"type": "json_schema", "json_schema": {"name": "fixture", "schema": schema}},
    })
    assert json.loads(chat["choices"][0]["message"]["content"]) == {"value": 7}
    print("chat.completions OK", chat["usage"]["completion_tokens"], "output tokens", flush=True)
    answer = request("/v1/responses", {"model": model, "input": "Reply with the word listo and nothing else."})
    assert answer["output"][0]["content"][0]["text"].strip().lower().rstrip(".") == "listo"
    print("responses OK", answer["usage"]["output_tokens"], "output tokens", flush=True)
