"""Review scenario: a long tool sequence in 1, 2, or 10 concurrent sessions.

Run: uv run pytest tests/test_tool_call.py -v
No shell commands or file operations execute: the replay server supplies results.
"""

import asyncio
import pytest
from pydantic import HttpUrl
from src.replay import CallTool, Text, Step, ToolSuccess
from src.sdk import Client, MockOptions
from tests.environment import HaasEnvironment


@pytest.mark.anyio
@pytest.mark.parametrize("session_count", [1, 2, 10], ids=["single", "two", "ten"])
async def test_long_tool_sequence(
    haas_environment: HaasEnvironment, session_count: int
):
    client = Client(haas_environment.coordinator_url)
    mock = haas_environment.mock_llm
    tool_count = 30
    ready = asyncio.Barrier(session_count)
    active_sessions: set[str] = set()
    peak_active = 0

    async def run(worker: int):
        nonlocal peak_active
        async with client.session(
            model="replay-main", executor=MockOptions(address=HttpUrl(mock.url))
        ) as session:
            steps: list[Step] = []
            outputs = []
            for item in range(tool_count):
                marker = f"worker-{worker}-operation-{item}"
                outputs.append(f"Mock result for {marker}.")
                if item % 3 == 0:
                    name, arguments = "read", {"filePath": f"/workspace/{marker}.txt"}
                elif item % 3 == 1:
                    name, arguments = (
                        "write",
                        {
                            "filePath": f"/workspace/{marker}.txt",
                            "content": f"Fictional report {marker}",
                        },
                    )
                else:
                    name, arguments = (
                        "bash",
                        {
                            "command": f"echo {marker}",
                            "description": f"Check fictional operation {marker}",
                        },
                    )
                steps.append(
                    Step(
                        parts=[
                            CallTool(
                                name=name,
                                arguments=arguments,
                                result=ToolSuccess(outputs[-1]),
                            )
                        ]
                    )
                )
            expected = f"Completed all {tool_count} operations for worker {worker}."
            steps.append(Step(parts=[Text(text=expected)]))
            replay = mock.add_session(
                session.id,
                {
                    "build": steps,
                    "title": [
                        Step(parts=[Text(text=f"Long task for worker {worker}")])
                    ],
                },
            )

            await ready.wait()
            assert len(haas_environment.database.sessions) == session_count
            await session.send_message(
                f"For fictional worker {worker}, inspect files, write reports, and run checks for {tool_count} operations."
            )
            reply = ""
            previous_id = 0
            async for event in session.listen():
                active_sessions.add(session.id)
                peak_active = max(peak_active, len(active_sessions))
                assert event.session_id == session.id
                assert event.id == previous_id + 1
                previous_id = event.id
                if event.type == "message.part.delta":
                    reply += event.data["delta"]
                if event.type == "turn.done":
                    break
            assert reply == expected
            replay.assert_complete()
            assert len(replay.tool_requests) == tool_count
            assert (
                len({request["call_id"] for request in replay.tool_requests})
                == tool_count
            )

            # Every mocked result must reach the very next model request.
            requests = [r for r in replay.requests if r["agent"] == "build"]
            assert len(requests) == tool_count + 1
            for output, followup in zip(outputs, requests[1:]):
                assert any(
                    message.get("role") == "tool"
                    and output in str(message.get("content"))
                    for message in followup["messages"]
                )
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
