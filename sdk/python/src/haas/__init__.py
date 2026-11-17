"""Python client for the HaaS API."""

from collections.abc import Sequence
from typing import Literal

import httpx

ReasoningEffort = Literal["none", "low", "medium", "high", "xhigh"]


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
        tools: Sequence[dict] = (),
    ) -> int:
        """Creates a session with its workspace and one agent. Returns the session's ID."""
        response = self._http.post(
            "/sessions",
            json={
                "memory_gbs": memory_gbs,
                "cpus": cpus,
                "disk_gbs": disk_gbs,
                "metadata": {
                    "harness_model": model,
                    "reasoning_effort": reasoning_effort,
                    "context_window": context_window,
                    "tools": list(tools),
                    "model_request_handler": {
                        "remote": {"url": model_url, "credentials": model_credentials},
                    },
                },
            },
        )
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
