"""Real OpenCode + local metadata/executor + fake LLM. No credentials or paid calls."""

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import sys
import tempfile
import threading
from urllib.request import Request, urlopen

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from third_party.opencode.server import serve


def request(url, body):
    with urlopen(
        Request(url, json.dumps(body).encode(), {"Content-Type": "application/json"}),
        timeout=90,
    ) as response:
        return json.load(response)


def smoke():
    calls = []
    model_requests = []
    with tempfile.TemporaryDirectory(prefix="haas-smoke-") as temporary:
        root = Path(temporary)
        remote = root / "remote"
        remote.mkdir()
        (remote / "hello.txt").write_text("hello from the remote executor")

        class Gateway(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object) -> None:
                pass

            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                if self.path == "/metadata":
                    calls.append((self.path, body))
                    return self.reply(
                        {
                            "directory": str(remote),
                            "worktree": str(remote),
                            "is_git_repo": False,
                            "platform": "haas-test-platform",
                            "date": "Mon Jan 01 2024",
                        }
                    )
                if self.path == "/execute":
                    calls.append((self.path, body))
                    if body["tool"] != "read" or body["args"] != {
                        "filePath": str(remote / "hello.txt")
                    }:
                        return self.reply({"error": "Unexpected tool request"}, 400)
                    return self.reply({"output": (remote / "hello.txt").read_text()})
                if self.path != "/v1/chat/completions":
                    return self.reply({"error": "Unknown endpoint"}, 404)
                model_requests.append(body)
                messages = body["messages"]
                has_tools = bool(body.get("tools"))
                has_result = any(message["role"] == "tool" for message in messages)
                if has_tools and not has_result:
                    delta = {
                        "role": "assistant",
                        "tool_calls": [
                            {
                                "index": 0,
                                "id": "call_smoke_read",
                                "type": "function",
                                "function": {
                                    "name": "read",
                                    "arguments": json.dumps(
                                        {"filePath": str(remote / "hello.txt")}
                                    ),
                                },
                            }
                        ],
                    }
                    finish = "tool_calls"
                else:
                    delta = {
                        "role": "assistant",
                        "content": "Smoke test complete" if has_tools else "Smoke test",
                    }
                    finish = "stop"
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.end_headers()
                for change, reason in [(delta, None), ({}, finish)]:
                    chunk = {
                        "id": "chatcmpl-smoke",
                        "object": "chat.completion.chunk",
                        "created": 1,
                        "model": "haas-test",
                        "choices": [
                            {"index": 0, "delta": change, "finish_reason": reason}
                        ],
                    }
                    self.wfile.write(f"data: {json.dumps(chunk)}\n\n".encode())
                self.wfile.write(b"data: [DONE]\n\n")

            def reply(self, body, status=200):
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(json.dumps(body).encode())

        gateway = ThreadingHTTPServer(("127.0.0.1", 0), Gateway)
        thread = threading.Thread(target=gateway.serve_forever, daemon=True)
        thread.start()
        base = f"http://127.0.0.1:{gateway.server_port}"
        try:
            with serve(
                executor_url=f"{base}/execute",
                metadata_url=f"{base}/metadata",
                llm_base_url=f"{base}/v1",
                model="haas-test",
                port=0,
                state_dir=root / "state",
            ) as (url, process):
                session = request(f"{url}/session", {})
                response = request(
                    f"{url}/session/{session['id']}/message",
                    {
                        "parts": [
                            {
                                "type": "text",
                                "text": "Read hello.txt from the execution workspace.",
                            }
                        ],
                    },
                )
                assert not response["info"].get("error"), response
                assert any(
                    part.get("text") == "Smoke test complete"
                    for part in response["parts"]
                ), response
                executions = [body for path, body in calls if path == "/execute"]
                assert len(executions) == 1, executions
                assert executions[0]["session_id"] == session["id"]
                assert executions[0]["call_id"] == "call_smoke_read"
                assert executions[0]["message_id"]
                agent_requests = [body for body in model_requests if body.get("tools")]
                assert len(agent_requests) >= 2, model_requests
                for body in agent_requests:
                    system = "\n".join(
                        m["content"] for m in body["messages"] if m["role"] == "system"
                    )
                    assert f"Working directory: {remote}" in system, system
                    assert (
                        "haas-test-platform" in system and "Mon Jan 01 2024" in system
                    ), system
                    assert str(root / "state" / "harness") not in system, system
                assert any(
                    m["role"] == "tool"
                    and "hello from the remote executor" in str(m["content"])
                    for body in agent_requests
                    for m in body["messages"]
                )
            assert process.poll() is not None
        finally:
            gateway.shutdown()
            gateway.server_close()
            thread.join()
    print(
        "PASS: real OpenCode loaded the plugin, replaced metadata, forwarded an identified read, and consumed its result."
    )


if __name__ == "__main__":
    smoke()
