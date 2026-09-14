"""Real OpenCode + local metadata/executor + fake LLM. No credentials or paid calls."""

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import sys
import tempfile
import threading
import time
import requests
import uvicorn
from pydantic import HttpUrl

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))
from src.harness_worker.harnesses.opencode import (
    OpenCodeConfig,
    OpenCodeHarness,
    OpenCodeRuntime,
)
from concurrent.futures import ThreadPoolExecutor
from src.coordinator.api import create_app
from src.coordinator.database import MemoryDatabase
from src.coordinator.discovery import RegistrationDiscovery, Worker
from src.coordinator.routers.llm import LLMConfig
from src.harness_worker.api import create_app as harness_app
from src.harness_worker.harnesses.base import HarnessEvent
from src.shared.server import serve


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

            def do_PUT(self):
                self.rfile.read(int(self.headers.get("Content-Length", 0)))
                self.send_response(204)
                self.end_headers()

            def do_DELETE(self):
                calls.append((self.path, {"deleted": True}))
                self.send_response(204)
                self.end_headers()

            def do_GET(self):
                if self.path.endswith("/metadata"):
                    calls.append((self.path, {}))
                    return self.reply(
                        {
                            "directory": str(remote),
                            "worktree": str(remote),
                            "is_git_repo": False,
                            "platform": "haas-test-platform",
                            "date": "Mon Jan 01 2024",
                        }
                    )
                return self.reply({"error": "Unknown endpoint"}, 404)

            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                if self.path.endswith("/tools"):
                    body = body["tool_data"]
                    calls.append((self.path, body))
                    if body["tool"] != "read" or body["args"] != {
                        "filePath": str(remote / "hello.txt")
                    }:
                        return self.reply({"error": "Unexpected tool request"}, 400)
                    return self.reply({"output": (remote / "hello.txt").read_text()})
                if self.path != "/v1/chat/completions":
                    return self.reply({"error": "Unknown endpoint"}, 404)
                assert body["model"] in {"haas-test", "haas-test-small"}, body
                model_requests.append(body)
                messages = body["messages"]
                assert all(
                    t["function"]["name"] != "task" for t in body.get("tools", [])
                ), "Subagent tool must be disabled"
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
        database = MemoryDatabase()
        discovery = RegistrationDiscovery()
        discovery.register(Worker(role="executor", url=HttpUrl(base)))
        application = create_app(
            database,
            discovery,
            LLMConfig(f"{base}/v1", None),
        )
        identities = []

        @application.middleware("http")
        async def capture_identity(request, call_next):
            if request.url.path.endswith("/chat/completions"):
                identities.append(request.headers.get("X-HaaS-Session-ID"))
            return await call_next(request)

        config = uvicorn.Config(
            application, host="127.0.0.1", port=0, log_level="error"
        )
        coordinator_socket = config.bind_socket()
        server = uvicorn.Server(config)
        coordinator_thread = threading.Thread(
            target=server.run, kwargs={"sockets": [coordinator_socket]}, daemon=True
        )
        coordinator_thread.start()
        deadline = time.monotonic() + 10
        while not server.started:
            if time.monotonic() > deadline:
                raise RuntimeError("Coordinator failed to start")
            time.sleep(0.01)
        coordinator_url = f"http://127.0.0.1:{coordinator_socket.getsockname()[1]}"
        try:
            project = Path(__file__).resolve().parents[3]
            settings = OpenCodeConfig(
                coordinator_url=coordinator_url,
                state_dir=root / "state",
                binary=project / ".haas/bin/opencode",
                plugin=project / ".haas/build/plugin.js",
            )
            runtime = OpenCodeRuntime(settings)
            harness = OpenCodeHarness(runtime)
            try:
                harness.start()
                process = runtime.process
                assert process is not None
                with serve(harness_app(harness)) as harness_url:
                    discovery.register(Worker(role="harness", url=HttpUrl(harness_url)))
                    for _ in range(2):
                        created = requests.post(
                            f"{coordinator_url}/sessions",
                            json={
                                "model": "haas-test",
                                "small_model": "haas-test-small",
                            },
                            timeout=30,
                        )
                        created.raise_for_status()
                    harness.create_session("1")  # Repeated workspace PUT is idempotent.
                    # Native IDs are inspected only to invoke OpenCode's compaction API.
                    response = requests.get(f"{runtime.url}/session", timeout=10)
                    response.raise_for_status()
                    remote_ids = {
                        s["metadata"]["haas_session_id"]: s["id"]
                        for s in response.json()
                    }

                    cursors = {"1": 0, "2": 0}

                    def run(session_id):
                        requests.post(
                            f"{coordinator_url}/sessions/{session_id}/messages",
                            json={
                                "message": "Read hello.txt from the execution workspace."
                            },
                            timeout=60,
                        ).raise_for_status()
                        with requests.get(
                            f"{coordinator_url}/sessions/{session_id}/events",
                            params={"after": cursors[session_id]},
                            stream=True,
                            timeout=60,
                        ) as response:
                            response.raise_for_status()
                            result = []
                            for line in response.iter_lines():
                                if line.startswith(b"data: "):
                                    data = json.loads(line[6:])
                                    cursors[session_id] = data.pop("id")
                                    event = HarnessEvent(**data)
                                    result.append(event)
                                    if event.type in ("turn.done", "error"):
                                        return result
                            raise AssertionError("Missing turn completion")

                    with ThreadPoolExecutor(max_workers=2) as pool:
                        results = list(pool.map(run, ["1", "2"]))
                    for session_id, events in zip(["1", "2"], results):
                        assert events[-1].type == "turn.done", events
                        assert all(
                            event.session_id == session_id for event in events
                        ), events
                        assert not any(event.type == "error" for event in events), (
                            events
                        )
                        assert "Smoke test complete" in str(events), events

                    executions = [
                        body for path, body in calls if path.endswith("/tools")
                    ]
                    assert len(executions) == 2, executions
                    assert {path for path, _ in calls if path.endswith("/tools")} == {
                        "/sessions/1/tools",
                        "/sessions/2/tools",
                    }
                    assert set(identities) == {"1", "2"}, identities
                    assert any(not body.get("tools") for body in model_requests), (
                        "Title call missing"
                    )
                    assert executions[0]["call_id"] == "call_smoke_read"
                    assert executions[0]["message_id"]
                    agent_requests = [
                        body for body in model_requests if body.get("tools")
                    ]
                    assert len(agent_requests) >= 2, model_requests
                    for body in agent_requests:
                        system = "\n".join(
                            m["content"]
                            for m in body["messages"]
                            if m["role"] == "system"
                        )
                        assert f"Working directory: {remote}" in system, system
                        assert (
                            "haas-test-platform" in system
                            and "Mon Jan 01 2024" in system
                        ), system
                        assert str(root / "state" / "harness") not in system, system
                    assert any(
                        m["role"] == "tool"
                        and "hello from the remote executor" in str(m["content"])
                        for body in agent_requests
                        for m in body["messages"]
                    )
                    # Explicit compaction also needs a session header.
                    before = len(model_requests)
                    summarized = requests.post(
                        f"{runtime.url}/session/{remote_ids['2']}/summarize",
                        json={"providerID": "haas", "modelID": "main"},
                        timeout=60,
                    )
                    summarized.raise_for_status()
                    assert len(model_requests) > before, (
                        "Compaction did not call the model"
                    )
                    assert identities[-1] == "2", identities
                    assert None not in identities
                    requests.delete(
                        f"{coordinator_url}/sessions/1", timeout=30
                    ).raise_for_status()
                    assert process.poll() is None
                    assert run("2")[-1].type == "turn.done"
                    requests.delete(
                        f"{coordinator_url}/sessions/2", timeout=30
                    ).raise_for_status()
                    assert database.sessions == {}
                    assert {path for path, body in calls if body.get("deleted")} == {
                        "/workspaces/1",
                        "/workspaces/2",
                    }
                    assert (
                        requests.get(f"{runtime.url}/session", timeout=10).json() == []
                    )
            finally:
                harness.stop()
            assert process.poll() is not None
        finally:
            server.should_exit = True
            coordinator_thread.join(timeout=10)
            coordinator_socket.close()
            gateway.shutdown()
            gateway.server_close()
            thread.join()
    print(
        "PASS: one OpenCode runtime streamed two sessions, forwarded tools, deleted sessions independently, and shut down."
    )


if __name__ == "__main__":
    smoke()
