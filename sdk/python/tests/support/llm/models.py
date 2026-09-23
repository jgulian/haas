"""Scenario data, independent of HTTP and the workspace implementation."""

from dataclasses import asdict, dataclass, field
from typing import Any


@dataclass(frozen=True, kw_only=True)
class Text:
    text: str
    type: str = field(default="text", init=False)


@dataclass(frozen=True, kw_only=True)
class Reasoning:
    text: str
    type: str = field(default="reasoning", init=False)


@dataclass(frozen=True, kw_only=True)
class ToolCall:
    name: str
    arguments: dict[str, Any]
    call_id: str
    type: str = field(default="tool_call", init=False)


@dataclass(frozen=True, kw_only=True)
class UserMessage:
    contains: str
    type: str = field(default="user_message", init=False)


@dataclass(frozen=True, kw_only=True)
class ToolResult:
    call_id: str
    contains: str
    type: str = field(default="tool_result", init=False)


Part = Text | Reasoning | ToolCall
Expectation = UserMessage | ToolResult


@dataclass(frozen=True, kw_only=True)
class Step:
    parts: tuple[Part, ...]
    expect: tuple[Expectation, ...] = ()
    chunk_size: int = 8
    optional: bool = False

    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict) -> "Step":
        kinds = {
            "text": Text,
            "reasoning": Reasoning,
            "tool_call": ToolCall,
            "user_message": UserMessage,
            "tool_result": ToolResult,
        }

        def decode(item):
            values = dict(item)
            kind = kinds[values.pop("type")]
            return kind(**values)

        values = dict(data)
        values["parts"] = tuple(decode(item) for item in values["parts"])
        values["expect"] = tuple(decode(item) for item in values.get("expect", []))
        return cls(**values)
