import json

from support.llm import Reasoning, Step, Text, ToolCall
from support.llm.protocol import stream


def test_stream_preserves_parts_and_fragments_multiple_tool_calls():
    calls = [
        ToolCall(name="read", arguments={"path": "héllo"}, call_id="a"),
        ToolCall(name="bash", arguments={"command": "pwd"}, call_id="b"),
    ]
    step = Step(
        parts=(Reasoning(text="think"), Text(text="hello"), *calls), chunk_size=2
    )
    frames = list(stream(step, response_id="id", model="mock"))
    assert frames[-1] == b"data: [DONE]\n\n"
    chunks = [
        json.loads(frame.decode().removeprefix("data: ")) for frame in frames[:-1]
    ]
    assert chunks[-1]["choices"][0]["finish_reason"] == "tool_calls"
    deltas = [chunk["choices"][0]["delta"] for chunk in chunks]
    assert "".join(delta.get("reasoning_content", "") for delta in deltas) == "think"
    assert "".join(delta.get("content", "") for delta in deltas) == "hello"
    for index, call in enumerate(calls):
        pieces = [
            tool
            for delta in deltas
            for tool in delta.get("tool_calls", [])
            if tool["index"] == index
        ]
        assert pieces[0]["id"] == call.call_id
        assert len(pieces) > 2
        assert (
            json.loads("".join(piece["function"]["arguments"] for piece in pieces))
            == call.arguments
        )
