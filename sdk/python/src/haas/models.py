from dataclasses import dataclass
from typing import Any, Literal, TypedDict

Event = dict[str, Any]

Consistency = Literal["interactive", "full"]


class Completed(TypedDict):
    type: Literal["completed"]


class Interrupted(TypedDict):
    type: Literal["interrupted"]
    reason: str | None


class Failed(TypedDict):
    type: Literal["failed"]
    message: str


TurnOutcome = Completed | Interrupted | Failed


class TokenUsage(TypedDict):
    """Model token counts; input excludes cache and output excludes reasoning."""

    input: int
    output: int
    reasoning: int | None
    cache_read: int | None
    cache_write: int | None


@dataclass(frozen=True)
class HaasUsage:
    """HaaS resource usage for the run, not cumulative session lifetime.

    Durations are seconds. None means unreported; zero means measured as zero.
    """

    vm_awake_seconds: float | None = None
    vm_asleep_seconds: float | None = None


@dataclass(frozen=True)
class RunUsage:
    """Independently reported model and HaaS usage for one run."""

    tokens: TokenUsage | None = None
    haas: HaasUsage | None = None


@dataclass(frozen=True)
class RunResult:
    """One finished run, shared by buffered and streaming execution.

    Events retain their server fields and delivery order, without cursor batches.
    Final output excludes reasoning and commentary; None means no final answer.
    Usage holds run-scoped token and HaaS totals when available.
    Failed and interrupted runs also have results; inspect outcome before using output.
    """

    events: list[Event]
    outcome: TurnOutcome
    final_output: str | None = None
    usage: RunUsage | None = None


@dataclass(frozen=True)
class EventBatch:
    cursor: int
    events: list[Event]

    @property
    def turn_done(self) -> bool:
        """True for any finished turn, including failed or interrupted turns."""
        return any(event["type"] == "turn_finished" for event in self.events)

    @classmethod
    def parse(cls, data: Any) -> "EventBatch":
        if not isinstance(data, dict):
            raise TypeError("Expected an event batch object")

        cursor = data.get("cursor")
        events = data.get("events")
        if type(cursor) is not int or cursor < 1:
            raise ValueError("Expected a positive event cursor")
        if not isinstance(events, list) or any(
            not isinstance(event, dict) or not isinstance(event.get("type"), str)
            for event in events
        ):
            raise ValueError("Expected a list of event objects with a type")

        return cls(cursor=cursor, events=events)
