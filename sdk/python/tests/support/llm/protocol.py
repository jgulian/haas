"""OpenAI Chat Completions SSE encoding. No scenario state lives here."""

import json
from collections.abc import Iterator

from .models import Reasoning, Step, Text, ToolCall


def chunks(text: str, size: int) -> Iterator[str]:
    for offset in range(0, len(text), size):
        yield text[offset : offset + size]


def stream(step: Step, *, response_id: str, model: str) -> Iterator[bytes]:
    def frame(delta, finish=None, usage=None):
        data = {
            "id": response_id,
            "object": "chat.completion.chunk",
            "created": 0,
            "model": model,
            "choices": [{"index": 0, "delta": delta, "finish_reason": finish}],
        }
        if usage is not None:
            data["usage"] = usage
        return f"data: {json.dumps(data, ensure_ascii=False)}\n\n".encode()

    yield frame({"role": "assistant"})
    tool_index = 0
    for part in step.parts:
        if isinstance(part, (Text, Reasoning)):
            field = "content" if isinstance(part, Text) else "reasoning_content"
            for chunk in chunks(part.text, step.chunk_size):
                yield frame({field: chunk})
        elif isinstance(part, ToolCall):
            yield frame(
                {
                    "tool_calls": [
                        {
                            "index": tool_index,
                            "id": part.call_id,
                            "type": "function",
                            "function": {"name": part.name, "arguments": ""},
                        }
                    ]
                }
            )
            for chunk in chunks(
                json.dumps(part.arguments, ensure_ascii=False), step.chunk_size
            ):
                yield frame(
                    {
                        "tool_calls": [
                            {"index": tool_index, "function": {"arguments": chunk}}
                        ]
                    }
                )
            tool_index += 1
    yield frame(
        {},
        "tool_calls" if tool_index else "stop",
        {"prompt_tokens": 10, "completion_tokens": 4, "total_tokens": 14},
    )
    yield b"data: [DONE]\n\n"
