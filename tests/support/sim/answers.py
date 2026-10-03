"""Scripted answers, as the data a responder sends: a model's reply is OpenAI Responses API
stream events, in the same shapes as the Rust harness tests' `text_result` and `call_result`."""

import json
from typing import Any


def text(id: str, text: str) -> dict[str, Any]:
    """A model reply with one assistant message."""
    item = {
        "type": "message",
        "id": f"msg_{id}",
        "role": "assistant",
        "status": "completed",
        "content": [{"type": "output_text", "text": text, "annotations": []}],
    }
    delta = {
        "type": "response.output_text.delta",
        "item_id": f"msg_{id}",
        "output_index": 0,
        "content_index": 0,
        "delta": text,
    }
    return _stream(id, [item], [delta])


def calls(id: str, *calls: tuple[str, str, Any]) -> dict[str, Any]:
    """A model reply with function calls, each given as (call ID, tool, arguments)."""
    items = [
        {
            "type": "function_call",
            "id": f"fc_{call_id}",
            "call_id": call_id,
            "name": name,
            "arguments": json.dumps(arguments),
            "status": "completed",
        }
        for call_id, name, arguments in calls
    ]
    return _stream(id, items, [])


def output(text: str) -> dict[str, Any]:
    """A client tool's result."""
    return {"type": "client", "output": text}


def _stream(
    id: str, items: list[dict[str, Any]], deltas: list[dict[str, Any]]
) -> dict[str, Any]:
    response = {"id": id, "created_at": 0, "model": "test-model"}
    events: list[dict[str, Any]] = [{"type": "response.created", "response": response}]
    for index, item in enumerate(items):
        events.append(
            {"type": "response.output_item.added", "output_index": index, "item": item}
        )
        if index == 0:
            events.extend(deltas)
        events.append(
            {"type": "response.output_item.done", "output_index": index, "item": item}
        )
    usage = {
        "input_tokens": 10,
        "input_tokens_details": {"cached_tokens": 0},
        "output_tokens": 5,
        "output_tokens_details": {"reasoning_tokens": 0},
        "total_tokens": 15,
    }
    events.append(
        {
            "type": "response.completed",
            "response": {
                **response,
                "status": "completed",
                "output": items,
                "usage": usage,
            },
        }
    )
    return {"type": "model", "events": events}
