"""An MCP server for the integration tests."""

import json
import threading
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


@dataclass
class McpTool:
    """A tool on a server from `serve_mcp`."""

    description: str
    input_schema: dict
    call: Callable[[dict], str]
    """Gives the tool's text result for the arguments it's called with."""


@contextmanager
def serve_mcp(
    tools: Mapping[str, McpTool], *, credentials: str | None = None
) -> Iterator[str]:
    """Serves an MCP server with `tools`, keyed by name, and gives its URL. With `credentials`, it
    answers only clients that send them as a bearer token."""

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            # The server has no stream to open, which a client hears as 405.
            self._answer(405)

        def do_POST(self):
            if (
                credentials is not None
                and self.headers["Authorization"] != f"Bearer {credentials}"
            ):
                return self._answer(401)
            request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            if "id" not in request:
                return self._answer(202)

            match request["method"]:
                case "initialize":
                    outcome = {
                        "result": {
                            "protocolVersion": request["params"]["protocolVersion"],
                            "capabilities": {"tools": {}},
                            "serverInfo": {"name": "test", "version": "1"},
                        }
                    }
                case "tools/list":
                    listed = [
                        {
                            "name": name,
                            "description": tool.description,
                            "inputSchema": tool.input_schema,
                        }
                        for name, tool in tools.items()
                    ]
                    outcome = {"result": {"tools": listed}}
                case "tools/call":
                    tool = tools[request["params"]["name"]]
                    text = tool.call(request["params"]["arguments"])
                    outcome = {"result": {"content": [{"type": "text", "text": text}]}}
                case _:
                    outcome = {"error": {"code": -32601, "message": "Method not found"}}

            self._answer(200, {"jsonrpc": "2.0", "id": request["id"], **outcome})

        def _answer(self, status: int, body: dict | None = None):
            encoded = b"" if body is None else json.dumps(body).encode()
            self.send_response(status)
            if body is not None:
                self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

    http = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    serving = threading.Thread(target=http.serve_forever)
    serving.start()
    try:
        yield f"http://127.0.0.1:{http.server_port}/mcp"
    finally:
        http.shutdown()
        serving.join()
        http.server_close()
