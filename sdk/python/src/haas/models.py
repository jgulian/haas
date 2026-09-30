from dataclasses import dataclass, field
from typing import Any, Literal

Executor = Literal["workspace", "client", "mcp"]


class HaasError(Exception):
    """A request the API refused, or an API that couldn't be reached."""


class InvalidRequest(HaasError):
    """The API rejected the request as malformed (HTTP 400)."""


class NotFound(HaasError):
    """The thread or workspace doesn't exist (HTTP 404)."""


class Conflict(HaasError):
    """The thread or workspace is dead (HTTP 409)."""


class ApiUnavailable(HaasError):
    """The API stayed unreachable for longer than the client's give_up_after."""


@dataclass(frozen=True)
class Consistency:
    """Which delivered results are never rolled back; see the workspace's consistency flags."""

    model: bool = False
    external_tool: bool = False
    workspace: bool = False


@dataclass(frozen=True)
class Tool:
    """A tool offered to a thread's model. Client tools are answered by a Responder."""

    name: str
    description: str
    parameters: dict[str, Any] = field(default_factory=lambda: {"type": "object"})
    executor: Executor = "client"


@dataclass(frozen=True)
class LogRow:
    event_id: int
    type: Literal["request", "response", "log", "rollback"]
    target: str | None
    responds_to: int | None
    data: Any

    @property
    def event(self) -> dict[str, Any] | None:
        """The harness event a log row carries, such as a turn_finished event."""
        if self.type == "log" and isinstance(self.data, dict):
            return self.data.get("event")
        return None

    @property
    def rolled_back(self) -> range | None:
        """For a rollback row, the event IDs it deleted, which readers should drop."""
        if self.type == "rollback":
            return range(self.data["from"], self.data["through"] + 1)
        return None


@dataclass(frozen=True)
class LogPage:
    rows: list[LogRow]
    next: int


@dataclass(frozen=True)
class ModelCall:
    """A model request: body is the OpenAI Responses API request the harness built."""

    workspace_id: int
    thread_id: int
    request_id: int
    body: dict[str, Any]


@dataclass(frozen=True)
class ToolCall:
    workspace_id: int
    thread_id: int
    request_id: int
    name: str
    arguments: Any
