"""Preserve ordered response parts on the SSE wire and aggregate JSON fields."""

import json
import pytest
from fastapi.testclient import TestClient
from src.replay import Step, Text, Reasoning, CallTool, ToolSuccess, MockLLM
from src.replay.api import create_app


@pytest.mark.parametrize("stream", [False, True])
def test_mixed_parts(stream):
    mock = MockLLM()
    mock.add_session(
        "1",
        {
            "build": [
                Step(
                    parts=[
                        Reasoning(text="Think first."),
                        Text(text="Read A."),
                        CallTool(
                            name="read",
                            arguments={"filePath": "/a"},
                            result=ToolSuccess("A"),
                        ),
                        Text(text="Then B."),
                        CallTool(
                            name="read",
                            arguments={"filePath": "/b"},
                            result=ToolSuccess("B"),
                        ),
                    ]
                )
            ]
        },
    )
    with TestClient(create_app(mock)) as client:
        response = client.post(
            "/v1/chat/completions",
            headers={
                "X-HaaS-Session-ID": "1",
                "X-HaaS-Agent": "build",
            },
            json={"model": "m", "messages": [], "stream": stream},
        )
        response.raise_for_status()
    if stream:
        chunks = [
            json.loads(line[6:])["choices"][0]
            for line in response.text.splitlines()
            if line.startswith("data: {")
        ]
        deltas = [c["delta"] for c in chunks]
        assert [next(iter(delta)) for delta in deltas if delta] == [
            "role",
            "reasoning_content",
            "content",
            "tool_calls",
            "content",
            "tool_calls",
        ]
        calls = [d["tool_calls"][0] for d in deltas if "tool_calls" in d]
        assert [c["index"] for c in calls] == [0, 1]
        assert chunks[-1]["finish_reason"] == "tool_calls"
    else:
        choice = response.json()["choices"][0]
        assert choice["message"]["reasoning_content"] == "Think first."
        assert choice["message"]["content"] == "Read A.Then B."
        assert len(choice["message"]["tool_calls"]) == 2
        assert choice["finish_reason"] == "tool_calls"
