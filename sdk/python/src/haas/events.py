"""The events of a thread's log, as `LogRow.event` decodes them. Start at `Event`.

Generated from `tests/fixtures/event_schema.json`, which pins the Rust `Event` enum in
`src/harness/event.rs`. Do not edit: run `uv run python scripts/sdk_events.py`.
"""

from __future__ import annotations

from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field
from typing_extensions import TypeAliasType


class TurnStarted(BaseModel):
    model_config = ConfigDict(
        frozen=True,
    )
    type: Literal["turn_started"]


class ToolStarted(BaseModel):
    model_config = ConfigDict(
        frozen=True,
    )
    arguments: Any
    call_id: str
    tool: str
    type: Literal["tool_started"]


class ToolFinished(BaseModel):
    model_config = ConfigDict(
        frozen=True,
    )
    call_id: str
    is_error: bool
    output: str
    type: Literal["tool_finished"]


class Completed(BaseModel):
    model_config = ConfigDict(
        frozen=True,
    )
    type: Literal["completed"]


class Interrupted(BaseModel):
    model_config = ConfigDict(
        frozen=True,
    )
    reason: str | None = None
    type: Literal["interrupted"]


class Failed(BaseModel):
    model_config = ConfigDict(
        frozen=True,
    )
    message: str
    type: Literal["failed"]


class TurnFinished(BaseModel):
    model_config = ConfigDict(
        frozen=True,
    )
    outcome: Completed | Interrupted | Failed
    type: Literal["turn_finished"]


class Content(BaseModel):
    model_config = ConfigDict(
        frozen=True,
    )
    kind: Literal["text", "reasoning"]
    message_id: str
    part_id: str
    text: str
    type: Literal["content"]


Event = TypeAliasType(
    "Event",
    Annotated[
        TurnStarted | TurnFinished | Content | ToolStarted | ToolFinished,
        Field(title="Event"),
    ],
)
"""
Harness-neutral events of a thread's log, authored by HaaS or decoded from the harness.
"""
