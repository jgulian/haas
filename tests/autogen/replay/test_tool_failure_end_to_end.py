"""A scripted tool error is recorded as a failure by real OpenCode."""

import pytest
from pydantic import HttpUrl
from src.replay import CallTool, Text, Step, ToolFailure
from src.sdk import Client, MockOptions
from tests.environment import HaasEnvironment


@pytest.mark.anyio
async def test_tool_failure_can_be_followed_by_reply(haas_environment: HaasEnvironment):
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
                            CallTool(
                                name="read",
                                arguments={"filePath": "/workspace/missing.txt"},
                                result=ToolFailure("File not found"),
                            )
                        ]
                    ),
                    Step(parts=[Text(text="I could not read the file.")]),
                ],
                "title": [Step(parts=[Text(text="Missing file")])],
            },
        )
        await session.send_message("Read /workspace/missing.txt")
        failed = []
        text = ""
        async for event in session.listen():
            if event.type == "message.part.updated":
                part = event.data.get("part", {})
                if (
                    part.get("type") == "tool"
                    and part.get("state", {}).get("status") == "error"
                ):
                    failed.append(part["state"]["error"])
            if event.type == "message.part.delta":
                text += event.data["delta"]
            if event.type == "turn.done":
                break
        assert any("File not found" in error for error in failed)
        assert text == "I could not read the file."
        replay.assert_complete()
        followup = [r for r in replay.requests if r["agent"] == "build"][1]
        assert any(
            m.get("role") == "tool" and "File not found" in str(m.get("content"))
            for m in followup["messages"]
        )
