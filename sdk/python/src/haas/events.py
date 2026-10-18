"""The events of a thread's log, as `LogRow.event` decodes them. Start at `Event`.

Generated from `tests/fixtures/event_schema.json`, which pins the Rust `Event` enum in
`src/harness/event.rs`. Do not edit: run `uv run python scripts/sdk_types.py`.
"""

from __future__ import annotations

from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field
from typing_extensions import TypeAliasType


class TurnStarted(BaseModel):
    """
    The harness started a turn for a user message that arrived while it was idle. Messages
    sent during a turn join it.
    """

    model_config = ConfigDict(
        frozen=True,
    )
    type: Literal["turn_started"]


class ToolStarted(BaseModel):
    """
    The model called a tool, named and with arguments as the harness shows them natively.
    """

    model_config = ConfigDict(
        frozen=True,
    )
    arguments: Any
    call_id: str
    """
    The ID its [`Event::ToolFinished`] carries too.
    """
    tool: str
    type: Literal["tool_started"]


class ToolFinished(BaseModel):
    """
    A tool call's output, exactly as the model sees it. `is_error` marks a call that failed or
    was aborted.
    """

    model_config = ConfigDict(
        frozen=True,
    )
    call_id: str
    is_error: bool
    output: str
    type: Literal["tool_finished"]


class ModelCalled(BaseModel):
    """
    The harness made one model call itself, which HaaS never saw: only what the harness
    recorded of it.
    """

    model_config = ConfigDict(
        frozen=True,
    )
    model: str
    response_id: str
    """
    The model endpoint's ID for its response.
    """
    type: Literal["model_called"]
    usage: Any
    """
    The call's token usage, as the harness reported it.
    """


class Completed(BaseModel):
    """
    The model finished its answer.
    """

    model_config = ConfigDict(
        frozen=True,
    )
    type: Literal["completed"]


class Interrupted(BaseModel):
    """
    An interrupt stopped the turn.
    """

    model_config = ConfigDict(
        frozen=True,
    )
    reason: str | None = None
    type: Literal["interrupted"]


class Failed(BaseModel):
    """
    The harness gave up on the turn; `message` is its explanation.
    """

    model_config = ConfigDict(
        frozen=True,
    )
    message: str
    type: Literal["failed"]


class TurnFinished(BaseModel):
    """
    The turn ended, and the harness is idle until the next user message.
    """

    model_config = ConfigDict(
        frozen=True,
    )
    outcome: Completed | Interrupted | Failed
    """
    How a turn ended.
    """
    type: Literal["turn_finished"]


class Content(BaseModel):
    """
    Text or reasoning the model wrote: one part of its message, whole, once the part is
    complete. Each part has one.
    """

    model_config = ConfigDict(
        frozen=True,
    )
    kind: Literal["text", "reasoning"]
    """
    Whether [`Event::Content`] is the model's answer or its reasoning.
    """
    message_id: str
    """
    The model's message the part belongs to.
    """
    part_id: str
    """
    Unique to the part within its message.
    """
    text: str
    type: Literal["content"]


Event = TypeAliasType(
    "Event",
    Annotated[
        TurnStarted | TurnFinished | Content | ToolStarted | ToolFinished | ModelCalled,
        Field(title="Event"),
    ],
)
"""
Harness-neutral events of a thread's log, authored by HaaS or decoded from the harness.
"""
