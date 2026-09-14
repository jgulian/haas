"""Public replay steps and explicit tool outcomes."""

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class ToolSuccess:
    output: str


@dataclass(frozen=True)
class ToolFailure:
    message: str


@dataclass(frozen=True, kw_only=True)
class CallTool:
    name: str
    arguments: dict[str, Any]
    result: ToolSuccess | ToolFailure


@dataclass(frozen=True, kw_only=True)
class Reply:
    text: str


@dataclass(frozen=True, kw_only=True)
class ModelResponse:
    text: str
    tool_calls: list[CallTool]


Step = CallTool | Reply | ModelResponse
