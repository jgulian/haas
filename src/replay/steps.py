"""One model response is a step containing ordered reasoning, text, and tools."""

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
class Text:
    text: str


@dataclass(frozen=True, kw_only=True)
class Reasoning:
    text: str


Part = Text | Reasoning | CallTool


@dataclass(frozen=True, kw_only=True)
class Step:
    parts: list[Part]
