"""Tests for the chat backend routes against an in-memory fake haas client."""

from pathlib import Path
from typing import Any, cast

from haas import Client
from server import SessionConfig, create_app
from starlette.testclient import TestClient

CONFIG = SessionConfig(
    model="fake-model",
    model_url="http://fake.invalid/responses",
    model_credentials="not-a-real-key",
    context_window=128_000,
)


class FakeHaas:
    """In-memory stand-in for `haas.Client` so tests never make network or model calls."""

    def __init__(self) -> None:
        self.uploads: list[bytes] = []
        self.sessions = 0
        self.instances: list[dict[str, Any]] = []
        self.harnesses: list[dict[str, Any]] = []
        self.unfrozen: list[int] = []
        self.messages: list[tuple[int, str]] = []
        self.interrupted: list[int] = []
        self.histories: dict[int, list[dict[str, Any]]] = {}

    def upload(self, data: bytes) -> str:
        self.uploads.append(data)
        return f"upload-{len(self.uploads)}"

    def create_session(self) -> int:
        self.sessions += 1
        self.histories[self.sessions] = []
        return self.sessions

    def add_instance(self, session: int, vm: dict[str, Any]) -> int:
        self.instances.append(vm)
        return len(self.instances) - 1

    def configure_codex_harness(
        self, session: int, agent: int, workspace: int, harness: dict[str, Any]
    ) -> None:
        self.harnesses.append(harness)

    def unfreeze(self, session: int) -> None:
        self.unfrozen.append(session)

    def send_message(self, session: int, text: str) -> None:
        self.messages.append((session, text))
        self.histories[session] += [
            {
                "checkpoint": None,
                "committed": False,
                "item": {
                    "type": "message",
                    "role": "user",
                    "content": [{"type": "input_text", "text": text}],
                },
            },
            {
                "checkpoint": None,
                "committed": False,
                "item": {
                    "type": "message",
                    "role": "assistant",
                    "content": [{"type": "output_text", "text": f"Echo: {text}"}],
                },
            },
        ]

    def history(self, session: int) -> list[dict[str, Any]]:
        return self.histories[session]

    def interrupt(self, session: int) -> None:
        self.interrupted.append(session)


def test_chat_server_creates_a_session_sends_a_message_reads_history_and_interrupts(
    tmp_path: Path,
) -> None:
    haas = FakeHaas()
    app = create_app(cast(Client, haas), CONFIG, tmp_path / "chats.json", {})
    client = TestClient(app)

    assert client.get("/").status_code == 200
    assert client.get("/api/chats").json() == {"chats": []}

    created = client.post("/api/chats")
    assert created.status_code == 201
    session = created.json()["session"]
    assert session == 1
    assert haas.harnesses[0]["model"] == "fake-model"
    assert haas.unfrozen == [1]

    sent = client.post(f"/api/chats/{session}/messages", json={"text": "Hello haas"})
    assert sent.status_code == 200
    assert sent.json()["chat"]["title"] == "Hello haas"
    assert haas.messages == [(1, "Hello haas")]

    fetched = client.get(f"/api/chats/{session}")
    assert fetched.status_code == 200
    assert fetched.json()["history"] == haas.histories[1]

    stopped = client.post(f"/api/chats/{session}/interrupt")
    assert stopped.status_code == 204
    assert haas.interrupted == [1]

    assert client.get("/api/chats/999").status_code == 404
    assert (
        client.post(f"/api/chats/{session}/messages", json={"text": "   "}).status_code
        == 400
    )


def test_a_chat_created_with_an_image_boots_its_workspace_from_that_image(
    tmp_path: Path,
) -> None:
    chrome = tmp_path / "chrome.tar"
    chrome.write_bytes(b"chrome layout")
    haas = FakeHaas()
    app = create_app(
        cast(Client, haas), CONFIG, tmp_path / "chats.json", {"chrome": chrome}
    )
    client = TestClient(app)

    assert client.get("/api/images").json() == {"images": ["chrome"]}

    created = client.post("/api/chats", json={"image": "chrome"})
    assert created.status_code == 201
    assert created.json()["image"] == "chrome"
    assert haas.uploads == [b"chrome layout"]
    workspace, agent = haas.instances
    assert workspace["Qemu"]["upload"] == {"OciImage": "upload-1"}
    assert "upload" not in agent["Firecracker"]
