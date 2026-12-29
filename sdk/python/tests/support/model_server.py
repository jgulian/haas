"""A model server for the integration tests."""

import json
import re
import threading
from collections.abc import Callable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Self

_CURRENT_DATE = re.compile(r"<current_date>\d{4}-\d{2}-\d{2}</current_date>")
_COMMAND_CHUNK_ID = re.compile(r"Chunk ID: [0-9a-f]+")
_COMMAND_WALL_TIME = re.compile(r"Wall time: [0-9.]+ seconds")
_COMMAND_SESSION_ID = re.compile(r"session ID (\d+)")
_WRITE_STDIN_SESSION_ID = re.compile(r'session_id\\": \d+')


class ModelServer:
    """A Responses API server that answers from `directory`, where the response to each
    `<key>.request.json` is `<key>.response.json`, which it streams, as Codex asks for it. A request
    gets the response whose request has the same `_stable_json`, and any other request gets a 500.
    `<session ID>` in a response becomes the session ID of the running command in the request's last
    input. It serves while it's entered."""

    def __init__(self, directory: Path):
        self._responses = {
            _stable_json(json.loads(request.read_text())): json.loads(
                (
                    directory
                    / f"{request.name.removesuffix('.request.json')}.response.json"
                ).read_text()
            )
            for request in directory.glob("*.request.json")
        }
        self.before_answering: Callable[[dict], None] = lambda request: None
        self._http = ThreadingHTTPServer(("127.0.0.1", 0), self._handler())
        self._serving = threading.Thread(target=self._http.serve_forever)
        self.url = f"http://127.0.0.1:{self._http.server_port}/v1/responses"

    def __enter__(self) -> Self:
        self._serving.start()

        return self

    def __exit__(self, *exception: object) -> None:
        self._http.shutdown()
        self._serving.join()
        self._http.server_close()

    def _handler(self) -> type[BaseHTTPRequestHandler]:
        server = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                request = json.loads(
                    self.rfile.read(int(self.headers["Content-Length"]))
                )
                response = server._responses.get(_stable_json(request))
                if response is None:
                    self.send_response(500)
                    self.end_headers()
                    return

                server.before_answering(request)

                running = _COMMAND_SESSION_ID.search(json.dumps(request["input"][-1]))
                body = _event_stream(response)
                if running is not None:
                    body = body.replace("<session ID>", running.group(1))
                body = body.encode()
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        return Handler


def _event_stream(response: dict) -> str:
    """`response` as the server-sent events of a streamed one: each item of its output as a whole,
    then the response."""
    events = [
        {"type": "response.output_item.done", "output_index": index, "item": item}
        for index, item in enumerate(response["output"])
    ]
    events.append({"type": "response.completed", "response": response})

    return "".join(
        f"event: {event['type']}\ndata: {json.dumps(event)}\n\n" for event in events
    )


def _stable_json(request: dict) -> str:
    """`request` as JSON, without what changes from run to run: its prompt cache key, its client
    metadata, its input items' IDs, the date in Codex's environment context, the chunk ID and wall
    time in a command's output, and a running command's session ID."""
    stable = {
        field: value
        for field, value in request.items()
        if field not in ("prompt_cache_key", "client_metadata")
    }
    stable["input"] = [
        {field: value for field, value in item.items() if field != "id"}
        for item in request["input"]
    ]

    stable_json = json.dumps(stable, sort_keys=True)
    for changing in (
        _CURRENT_DATE,
        _COMMAND_CHUNK_ID,
        _COMMAND_WALL_TIME,
        _COMMAND_SESSION_ID,
        _WRITE_STDIN_SESSION_ID,
    ):
        stable_json = changing.sub("", stable_json)

    return stable_json
