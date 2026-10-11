"""The values and errors the rest of the SDK shares: log rows and pages, turn results, workspace
settings, the `Model` protocol a responder calls, and the `HaasError` hierarchy. Imports only
`events` at runtime. Start at `LogRow`.
"""

from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, Protocol

from pydantic import TypeAdapter

from .events import Completed, Event, Interrupted

if TYPE_CHECKING:
    from ._client import Workspace

EVENTS = TypeAdapter(Event)


class HaasError(Exception):
    """A request the API refused, an API that couldn't be reached, or a workspace source that
    couldn't be fetched."""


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
class CommandTime:
    """How long a thread's commands have run in its workspace, counting time when several run
    at once only once: a command counts from when it started in the guest until it exited, and
    time the workspace spends saved adds nothing."""

    step_ms: int
    """How much `total_ms` grew since the thread's previous workspace response."""
    total_ms: int


@dataclass(frozen=True)
class VmUsage:
    """What a workspace's whole VM has used on the host, measured from outside the guest across
    every thread on the workspace; a rollback rewinds it with the workspace."""

    cpu_ms: int
    """CPU time of the VM's process, its virtual CPUs included."""
    cpu_stall_ms: int
    """How long some of the VM's work waited for a host CPU."""
    memory_stall_ms: int
    """How long some of the VM's work waited on host memory reclaim."""
    io_stall_ms: int
    """How long some of the VM's work waited on host IO."""
    memory_peak_bytes: int
    """The most resident memory the VM's process held at once."""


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
        output had no harness-neutral meaning carries none, and one with no output at all has
        null data."""
        if (
            self.type == "log"
            and self.data is not None
            and self.data["event"] is not None
        ):
            return EVENTS.validate_python(self.data["event"])
        return None

    @property
    def command_time(self) -> CommandTime | None:
        """For a workspace response row, the thread's command time once it was answered."""
        if self.type == "response" and self.data["type"] == "workspace":
            return CommandTime(**self.data["command_time"])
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
    """A model request: body is the OpenAI Responses API request the harness built. The log and
    the responder's websocket carry its images as file-store references; the responder downloads
    them, so body holds them as `data:` URLs."""

    workspace_id: int
    thread_id: int
    request_id: int
    body: dict[str, Any]


@dataclass(frozen=True)
class Git:
    """A Git repository to build a workspace from: a URL, or a path to a local repository or
    worktree. The SDK clones it on this machine, with this machine's Git and credentials, and
    uploads the clone checked out at `ref` (a branch, tag or commit) or else at the repository's
    HEAD, with its `.git` (history, branches and tags) unless `include_git` is false. Only
    committed files arrive: a local repository's uncommitted changes and its untracked and
    ignored files stay behind."""

    repository: str | Path
    ref: str | None = None
    include_git: bool = True


@dataclass(frozen=True)
class ToolContext:
    """What a tool call answers and where it came from; every tool takes one first. `workspace`
    is the calling thread's, bound to it. A request delivered again, as after a responder
    restart while the tool ran, has the same ids, so a tool with side effects keys its work on
    `thread_id` and `request_id` to do it once."""

    workspace: "Workspace"
    thread_id: int
    request_id: int


class Model(Protocol):
    """Answers a thread's model calls, such as `haas.openai.OpenAIModel`. `respond` takes the
    Responses API request the harness built and returns the response's stream events; what it
    raises reaches the harness as an error event."""

    name: str

    async def respond(self, call: ModelCall) -> list[dict[str, Any]]: ...
