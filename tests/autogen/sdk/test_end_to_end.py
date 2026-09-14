"""Concurrent SDK sessions against real coordinator, worker, and OpenCode APIs."""

import asyncio
from contextlib import aclosing
import pytest
from src.replay import Text, Step
from src.sdk import Client
from tests.environment import HaasEnvironment


@pytest.mark.anyio
async def test_parallel_sessions(haas_environment: HaasEnvironment):
    client = Client(haas_environment.coordinator_url)

    async def run(color: str):
        prompt = f"Reply with exactly {color}. Do not use tools."
        async with client.session(
            model="replay-main", small_model="replay-title"
        ) as session:
            replay = haas_environment.mock_llm.add_session(
                session.id,
                {
                    "build": [Step(parts=[Text(text=color)])],
                    "title": [Step(parts=[Text(text=f"{color} reply")])],
                },
            )
            await session.send_message(prompt)
            events = []
            async with aclosing(session.listen()) as listener:
                async for event in listener:
                    events.append(event)
                    if event.type == "turn.done":
                        break
            assert events[-1].type == "turn.done"
            assert all(event.session_id == session.id for event in events)
            assert (
                "".join(
                    event.data["delta"]
                    for event in events
                    if event.type == "message.part.delta"
                )
                == color
            )
            replay.assert_complete()
            return session.id

    ids = await asyncio.gather(run("blue"), run("green"))
    assert len(set(ids)) == 2
    assert haas_environment.database.sessions == {}
    assert list(haas_environment.workspaces_dir.iterdir()) == []
