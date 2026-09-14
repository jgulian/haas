"""Review scenario: repeated turns and tool calls in 1, 2, or 10 sessions.

Run: uv run pytest tests/test_end_to_end.py -v
Requires `bun run setup`; all LLM responses and tool execution are mocked.
"""

import asyncio
from contextlib import aclosing
import pytest
from pydantic import HttpUrl
from src.replay import CallTool, Text, Step, ToolSuccess
from src.sdk import Client, MockOptions
from tests.environment import HaasEnvironment


@pytest.mark.anyio
@pytest.mark.parametrize("session_count", [1, 2, 10], ids=["single", "two", "ten"])
async def test_multiple_turns(haas_environment: HaasEnvironment, session_count: int):
    client = Client(haas_environment.coordinator_url)
    mock = haas_environment.mock_llm
    turns = 5
    tools_per_turn = 4
    ready = asyncio.Barrier(session_count)
    active_sessions: set[str] = set()
    peak_active = 0

    async def run(worker: int):
        nonlocal peak_active
        async with client.session(
            model="replay-main", executor=MockOptions(address=HttpUrl(mock.url))
        ) as session:
            steps: list[Step] = []
            prompts = []
            replies = []
            for turn in range(turns):
                marker = f"worker-{worker}-turn-{turn}"
                prompts.append(
                    f"Inspect the four fictional files for {marker} and summarize them."
                )
                replies.append(f"Finished inspecting {marker}.")
                for item in range(tools_per_turn):
                    steps.append(
                        Step(
                            parts=[
                                CallTool(
                                    name="read",
                                    arguments={
                                        "filePath": f"/workspace/{marker}/file-{item}.txt"
                                    },
                                    result=ToolSuccess(
                                        f"Fictional contents for {marker}, file {item}."
                                    ),
                                )
                            ]
                        )
                    )
                steps.append(Step(parts=[Text(text=replies[-1])]))
            replay = mock.add_session(
                session.id,
                {
                    "build": steps,
                    "title": [Step(parts=[Text(text=f"Inspect worker {worker}")])],
                },
            )

            await ready.wait()
            assert len(haas_environment.database.sessions) == session_count
            previous_cursor = 0
            for prompt, expected in zip(prompts, replies):
                await session.send_message(prompt)
                reply = ""
                async with aclosing(session.listen()) as listener:
                    async for event in listener:
                        active_sessions.add(session.id)
                        peak_active = max(peak_active, len(active_sessions))
                        assert event.session_id == session.id
                        assert event.id == previous_cursor + 1
                        previous_cursor = event.id
                        if event.type == "message.part.delta":
                            reply += event.data["delta"]
                        if event.type == "turn.done":
                            break
                assert reply == expected
                assert session.cursor == previous_cursor

            replay.assert_complete()
            assert len(replay.tool_requests) == turns * tools_per_turn
            assert len(
                [r for r in replay.requests if r["agent"] == "build"]
            ) == turns * (tools_per_turn + 1)
            active_sessions.remove(session.id)
            return session.id

    async with asyncio.timeout(300):
        async with asyncio.TaskGroup() as group:
            tasks = [group.create_task(run(worker)) for worker in range(session_count)]
    assert (
        peak_active == session_count
    )  # All sessions delivered events before any finished.
    assert len({task.result() for task in tasks}) == session_count
    assert haas_environment.database.sessions == {}
    assert not haas_environment.workspaces_dir.exists() or not list(
        haas_environment.workspaces_dir.iterdir()
    )
