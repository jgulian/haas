import asyncio
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import openai
import pytest
from haas import ModelCall
from haas.openai import OpenAIModel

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
    a request for the model named `refused`."""
    requests = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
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
    yield f"http://127.0.0.1:{server.server_port}/v1", requests
    server.shutdown()


def call(body):
    return ModelCall(workspace_id=1, thread_id=2, request_id=3, body=body)


def test_the_harness_request_streams_as_is_and_the_events_come_back_unchanged(
    endpoint,
):
    url, requests = endpoint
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
    url, _ = endpoint
    model = OpenAIModel("refused", base_url=url, api_key="sk-test")

    with pytest.raises(openai.BadRequestError, match="unknown model"):
        asyncio.run(model.respond(call({"input": []})))
