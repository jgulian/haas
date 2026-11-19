"""Python client for the HaaS API."""

import json
from collections.abc import Mapping
from typing import Literal, TypedDict

import httpx

ReasoningEffort = Literal["none", "low", "medium", "high", "xhigh"]


class McpServer(TypedDict):
    """A remote MCP server. `credentials`, for a server that takes them, are sent as a bearer token."""

    url: str
    credentials: str | None


class Client:
    """A client for the HaaS API at `base_url`."""

    def __init__(self, base_url: str):
        self._http = httpx.Client(base_url=base_url)

    def create_session(
        self,
        *,
        model: str,
        model_url: str,
        model_credentials: str,
        context_window: int,
        memory_gbs: int,
        cpus: int,
        disk_gbs: int,
        reasoning_effort: ReasoningEffort | None = None,
        mcp_servers: Mapping[str, McpServer] | None = None,
        workspace_archive: bytes | None = None,
    ) -> int:
        """Creates a session with its workspace and one agent. Returns the session's ID.
        `workspace_archive` is a tar.gz unpacked into the workspace."""
        config = {
            "harness": {
                "model": model,
                "reasoning_effort": reasoning_effort,
                "context_window": context_window,
                "mcp_servers": dict(mcp_servers or {}),
                "model_request_handler": {
                    "remote": {"url": model_url, "credentials": model_credentials},
                },
            },
            "workspace": {"memory_gbs": memory_gbs, "cpus": cpus, "disk_gbs": disk_gbs},
        }
        parts = {"config": (None, json.dumps(config), "application/json")}
        if workspace_archive is not None:
            parts["workspace_archive"] = (
                "workspace.tar.gz",
                workspace_archive,
                "application/gzip",
            )
        response = self._http.post("/sessions", files=parts)
        response.raise_for_status()
        return response.json()["session"]

    def send_message(self, session: int, text: str, *, interrupt: bool = False) -> None:
        """Joins the agent's running turn, or starts one. With `interrupt`, ends the running turn first."""
        response = self._http.post(
            f"/sessions/{session}/messages",
            json={"steer": {"text": text, "interrupt": interrupt}},
        )
        response.raise_for_status()

    def history(self, session: int) -> list[dict]:
        """The agent's history, oldest first."""
        response = self._http.get(f"/sessions/{session}/history")
        response.raise_for_status()
        return response.json()

    def interrupt(self, session: int) -> None:
        """Ends the agent's running turn."""
        response = self._http.post(f"/sessions/{session}/messages", json="interrupt")
        response.raise_for_status()

    def checkpoint(self, session: int, *, frozen: bool = False) -> int:
        response = self._http.post(
            f"/sessions/{session}/checkpoint",
            json={"frozen": frozen},
        )
        response.raise_for_status()
        return response.json()["checkpoint"]

    def restore(self, session: int, checkpoint: int) -> None:
        response = self._http.post(
            f"/sessions/{session}/restore",
            json={"checkpoint": checkpoint},
        )
        response.raise_for_status()
