"""One LLM response can contain text and multiple tools, including bare bash args."""

import pytest
from pydantic import HttpUrl
from src.replay import CallTool, Text, Reasoning, Step, ToolSuccess
from src.sdk import Client, MockOptions
from tests.environment import HaasEnvironment


@pytest.mark.anyio
async def test_tool_batch(haas_environment: HaasEnvironment):
    mock = haas_environment.mock_llm
    async with Client(haas_environment.coordinator_url).session(
        model="replay-main",
        executor=MockOptions(address=HttpUrl(mock.url)),
    ) as session:
        replay = mock.add_session(
            session.id,
            {
                "build": [
                    Step(
                        parts=[
                            Reasoning(text="I will inspect the two files."),
                            Text(text="Checking both files."),
                            CallTool(
                                name="bash",
                                arguments={"command": "cat /workspace/a"},
                                result=ToolSuccess("File A"),
                            ),
                            CallTool(
                                name="read",
                                arguments={"filePath": "/workspace/b"},
                                result=ToolSuccess("File B"),
                            ),
                        ]
                    ),
                    Step(parts=[Text(text="Both checked.")]),
                ],
                "title": [Step(parts=[Text(text="Check files")])],
            },
        )
        await session.send_message("Check files a and b.")
        text = ""
        reasoning_seen = False
        async for event in session.listen():
            if event.type == "message.part.updated":
                reasoning_seen |= event.data.get("part", {}).get("type") == "reasoning"
            if event.type == "message.part.delta":
                text += event.data["delta"]
            if event.type == "turn.done":
                break
        assert reasoning_seen
        assert "Checking both files." in text
        assert text.endswith("Both checked.")
        replay.assert_complete()
        assert len(replay.tool_requests) == 2
        requests = [r for r in replay.requests if r["agent"] == "build"]
        assert len(requests) == 2
        returned = [m for m in requests[1]["messages"] if m.get("role") == "tool"]
        assert len(returned) == 2
        assert any("File A" in str(m["content"]) for m in returned)
        assert any("File B" in str(m["content"]) for m in returned)
