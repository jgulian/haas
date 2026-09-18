import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote, urlsplit

from .controller import Controller, ScenarioError
from .models import Step
from .protocol import stream


class Server(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, address, controller: Controller | None = None):
        self.controller = controller if controller is not None else Controller()
        super().__init__(address, Handler)


class Handler(BaseHTTPRequestHandler):
    server: Server

    def _json(self, status: int, data: dict):
        body = json.dumps(data).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _session_id(self):
        path = urlsplit(self.path).path
        prefix = "/scenarios/"
        return unquote(path[len(prefix) :]) if path.startswith(prefix) else None

    def _body(self):
        length = int(self.headers.get("Content-Length", "0"))
        if not 0 < length <= 16 * 1024 * 1024:
            raise ValueError("Expected a JSON body of at most 16 MiB")
        body = json.loads(self.rfile.read(length))
        if not isinstance(body, dict):
            raise TypeError("Expected a JSON object")
        return body

    def do_PUT(self):
        session_id = self._session_id()
        if session_id is None:
            self._json(404, {"error": "Unknown endpoint"})
            return
        try:
            body = self._body()
            agents = {
                agent: [Step.from_dict(step) for step in steps]
                for agent, steps in body["agents"].items()
            }
            self.server.controller.program(session_id, agents)
        except (ValueError, KeyError, TypeError, AttributeError) as error:
            self._json(400, {"error": str(error)})
            return
        self._json(201, {"session_id": session_id})

    def do_GET(self):
        session_id = self._session_id()
        if session_id is None:
            self._json(404, {"error": "Unknown endpoint"})
            return
        try:
            status = self.server.controller.status(session_id)
        except ScenarioError as error:
            self._json(404, {"error": str(error)})
            return
        self._json(200, status)

    def do_POST(self):
        if self.path != "/v1/chat/completions":
            self._json(404, {"error": "Unknown endpoint"})
            return
        try:
            body = self._body()
            if body.get("stream") is not True:
                raise ValueError("Only streaming Chat Completions are supported")
            session_id = self.headers.get("x-haas-session-id", "")
            agent = self.headers.get("x-haas-agent", "")
            if not session_id or not agent:
                raise ValueError("Session and agent headers are required")
            step, index = self.server.controller.respond(session_id, agent, body)
        except (ValueError, KeyError, TypeError) as error:
            self._json(400, {"error": str(error)})
            return

        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.end_headers()
        try:
            for chunk in stream(
                step, response_id=f"mock-{index}", model=body.get("model", "mock")
            ):
                self.wfile.write(chunk)
                self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError):
            pass
