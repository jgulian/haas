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

    def __post_init__(self):
        if type(self.chunk_size) is not int or self.chunk_size < 1:
            raise ValueError("chunk_size must be a positive integer")
        if type(self.optional) is not bool:
            raise ValueError("optional must be a boolean")
        if any(
            not isinstance(part, (Text, Reasoning, ToolCall)) for part in self.parts
        ):
            raise ValueError("Unknown response part")
        if any(not isinstance(item, (UserMessage, ToolResult)) for item in self.expect):
            raise ValueError("Unknown request expectation")
        for part in self.parts:
            if isinstance(part, (Text, Reasoning)) and not isinstance(part.text, str):
                raise TypeError("Response text must be a string")
            if isinstance(part, ToolCall) and (
                not isinstance(part.arguments, dict)
                or not isinstance(part.name, str)
                or not part.name
                or not isinstance(part.call_id, str)
                or not part.call_id
            ):
                raise ValueError(
                    "Tool calls need a name, call ID, and arguments object"
                )
        for item in self.expect:
            if not isinstance(item.contains, str):
                raise TypeError("Expected content must be a string")
            if isinstance(item, ToolResult) and (
                not isinstance(item.call_id, str) or not item.call_id
            ):
                raise ValueError("Expected tool results need a call ID")
        calls = [part.call_id for part in self.parts if isinstance(part, ToolCall)]
        if len(set(calls)) != len(calls):
            raise ValueError("Tool call IDs must be unique within a step")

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
