import asyncio
import json
import stat
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from itertools import pairwise
from urllib.parse import parse_qs

import openai
import pytest
from haas import ModelCall
from haas.openai import OpenAIModel

TOKENS = {
    "id_token": "id-2",
    "access_token": "access-2",
    "refresh_token": "refresh-2",
    "token_type": "Bearer",
    "expires_in": 3600,
    "scope": "chatgpt.tokens.use.direct email offline_access openid profile resource.invoke",
}

EVENTS = [
    {
        "type": "response.created",
        "sequence_number": 0,
        "response": {"id": "r1", "status": "in_progress"},
    },
    {
        "type": "response.output_text.delta",
        "sequence_number": 1,
        "item_id": "m1",
        "delta": "Hi",
        "provider_only": {"cost": 1},
    },
    {
        "type": "response.completed",
        "sequence_number": 2,
        "response": {"id": "r1", "status": "completed"},
    },
]


@pytest.fixture
def endpoint():
    """A local Responses API endpoint that records each request. It streams EVENTS, or refuses
    a request for the model named `refused`. `/token` answers an OAuth refresh with TOKENS."""
    requests = []
    arrivals = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            raw = self.rfile.read(int(self.headers["Content-Length"]))
            if self.path == "/token":
                requests.append((self.path, parse_qs(raw.decode())))
                reply = json.dumps(TOKENS).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(reply)))
                self.end_headers()
                self.wfile.write(reply)
                return
            body = json.loads(raw)
            arrivals.append(time.monotonic())
            requests.append((self.path, self.headers["Authorization"], body))
            if body["model"] == "refused":
                error = json.dumps({"error": {"message": "unknown model"}}).encode()
                self.send_response(400)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(error)))
                self.end_headers()
                self.wfile.write(error)
                return
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            for event in EVENTS:
                self.wfile.write(
                    f"event: {event['type']}\ndata: {json.dumps(event)}\n\n".encode()
                )

        def log_message(self, format, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_port}/v1", requests, arrivals
    server.shutdown()


def call(body):
    return ModelCall(workspace_id=1, thread_id=2, request_id=3, body=body)


def test_the_harness_request_streams_as_is_and_the_events_come_back_unchanged(
    endpoint,
):
    url, requests, _ = endpoint
    model = OpenAIModel("gpt-test", base_url=url, api_key="sk-test")
    body = {"model": "harness", "input": [], "stream": False, "harness_only": [1]}

    events = asyncio.run(model.respond(call(body)))

    assert events == EVENTS
    assert requests == [
        (
            "/v1/responses",
            "Bearer sk-test",
            {"model": "gpt-test", "input": [], "stream": True, "harness_only": [1]},
        )
    ]


def test_a_refused_request_raises(endpoint):
    url, _, _ = endpoint
    model = OpenAIModel("refused", base_url=url, api_key="sk-test")

    with pytest.raises(openai.BadRequestError, match="unknown model"):
        asyncio.run(model.respond(call({"input": []})))


def respond_at_once(model, count):
    async def all_calls():
        return await asyncio.gather(
            *(model.respond(call({"input": []})) for _ in range(count))
        )

    return asyncio.run(all_calls())


def test_calls_start_spaced_by_the_rate_limit(endpoint):
    url, _, arrivals = endpoint
    model = OpenAIModel(
        "gpt-test", base_url=url, api_key="sk-test", requests_per_minute=600
    )

    results = respond_at_once(model, 3)

    assert results == [EVENTS] * 3
    gaps = [later - earlier for earlier, later in pairwise(arrivals)]
    assert len(gaps) == 2
    assert all(gap >= 0.08 for gap in gaps), gaps


def test_calls_without_a_rate_limit_start_at_once(endpoint):
    url, _, arrivals = endpoint
    model = OpenAIModel("gpt-test", base_url=url, api_key="sk-test")

    respond_at_once(model, 3)

    assert len(arrivals) == 3
    assert arrivals[-1] - arrivals[0] < 0.1


def test_a_chatgpt_plan_session_refreshes_its_expired_token_and_turns_store_off(
    endpoint, tmp_path, monkeypatch
):
    url, requests, _ = endpoint
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setattr("haas.openai.TOKEN_URL", url.removesuffix("/v1") + "/token")
    session = tmp_path / ".config/openhaas/chatgpt.json"
    session.parent.mkdir(parents=True)
    session.write_text(
        json.dumps(
            {
                "host_id": "urn:uuid:host",
                "client_id": "oaiapp_1",
                "id_token": "id-1",
                "access_token": "access-1",
                "refresh_token": "refresh-1",
                "expires_at": time.time() - 1,
            }
        )
    )
    model = OpenAIModel("gpt-test", base_url=url, sign_in_with_chatgpt=True)

    asyncio.run(model.respond(call({"input": [], "store": True})))

    assert requests == [
        (
            "/token",
            {
                "grant_type": ["refresh_token"],
                "client_id": ["oaiapp_1"],
                "refresh_token": ["refresh-1"],
                "resource": ["https://api.openai.com/v1"],
            },
        ),
        (
            "/v1/responses",
            "Bearer access-2",
            {"input": [], "store": False, "model": "gpt-test", "stream": True},
        ),
    ]
    saved = json.loads(session.read_text())
    assert saved["refresh_token"] == "refresh-2"
    assert saved["host_id"] == "urn:uuid:host"
    assert stat.S_IMODE(session.stat().st_mode) == 0o600


def test_models_signed_in_with_chatgpt_share_one_session(
    endpoint, tmp_path, monkeypatch
):
    url, requests, _ = endpoint
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setattr("haas.openai.TOKEN_URL", url.removesuffix("/v1") + "/token")
    session = tmp_path / ".config/openhaas/chatgpt.json"
    session.parent.mkdir(parents=True)
    session.write_text(
        json.dumps(
            {
                "host_id": "urn:uuid:host",
                "client_id": "oaiapp_1",
                "id_token": "id-1",
                "access_token": "access-1",
                "refresh_token": "refresh-1",
                "expires_at": time.time() - 1,
            }
        )
    )
    first = OpenAIModel("gpt-a", base_url=url, sign_in_with_chatgpt=True)
    second = OpenAIModel("gpt-b", base_url=url, sign_in_with_chatgpt=True)

    async def both():
        await first.respond(call({"input": []}))
        await second.respond(call({"input": []}))

    asyncio.run(both())

    tokens = [request for request in requests if request[0] == "/token"]
    assert len(tokens) == 1
    assert [request[1] for request in requests if request[0] == "/v1/responses"] == [
        "Bearer access-2",
        "Bearer access-2",
    ]


def test_an_api_key_and_chatgpt_sign_in_together_are_refused():
    with pytest.raises(ValueError, match="not both"):
        OpenAIModel(
            "gpt-test", base_url="http://x", api_key="k", sign_in_with_chatgpt=True
        )
