from dataclasses import dataclass, field
from typing import Any, Literal

from pydantic import TypeAdapter

from .events import Completed, Event, Interrupted

EVENTS = TypeAdapter(Event)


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


class ThreadBusy(HaasError):
    """`Thread.run` found a turn already running, so it sent nothing."""


class TurnFailed(HaasError):
    """The harness reported that the turn failed; the message is the harness's."""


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


@dataclass(frozen=True)
class LogRow:
    event_id: int
    type: Literal["request", "response", "log", "rollback"]
    target: str | None
    responds_to: int | None
    data: Any

    @property
    def event(self) -> Event | None:
        """The harness event a log row carries, such as `TurnFinished`. A log row whose harness
        output had no harness-neutral meaning carries none."""
        if self.type == "log" and self.data["event"] is not None:
            return EVENTS.validate_python(self.data["event"])
        return None

    @property
    def rolled_back(self) -> range | None:
        """For a rollback row, the event IDs it deleted, which readers should drop: everything from
        its `from` up to the row itself."""
        if self.type == "rollback":
            return range(self.data["from"], self.event_id)
        return None


@dataclass(frozen=True)
class LogPage:
    rows: list[LogRow]
    next: int


@dataclass(frozen=True)
class TurnResult:
    """How a turn that `Thread.run` waited for ended. `text` is the model's last text in the
    turn, or None when it wrote none."""

    text: str | None
    outcome: Completed | Interrupted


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
