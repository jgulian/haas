import asyncio
from collections import Counter
from pathlib import Path
from typing import Any

import pytest
from sim import answers
from sim.api import Api, Request
from sim.process import Process

ECHO = {
    "name": "echo",
    "description": "Echo the given text.",
    "parameters": {
        "type": "object",
        "properties": {"text": {"type": "string"}},
        "required": ["text"],
    },
}


@pytest.mark.parametrize("harness", ["codex", "opencode"])
def test_a_turn_with_a_client_tool_completes(tmp_path: Path, harness: str):
    haas = Process.all_in_one(tmp_path)
    haas.start()
    replies = iter(
        [
            answers.calls("r1", ("call_1", "echo", {"text": "hello"})),
            answers.text("r2", "Done."),
        ]
    )

    async def answer(request: Request) -> dict[str, Any]:
        if request.target == "client":
            return answers.output(request.data["arguments"]["text"])
        return next(replies)

    async def scenario():
        async with Api(haas.url) as api:
            workspace = await api.create_workspace()
            thread = await api.create_thread(
                workspace, harness=harness, model="gpt-5.1-codex", tools=[ECHO]
            )
            async with api.responder([workspace]) as responder:
                message = await api.send(thread, "Echo hello")
                rows = await asyncio.wait_for(
                    responder.serve(answer, until=api.finish_turn(thread, message)),
                    timeout=600,
                )

            assert rows[-1].event == {
                "type": "turn_finished",
                "outcome": {"type": "completed"},
            }
            log = await api.log(thread)
            answered = Counter(row.responds_to for row in log if row.responds_to)
            assert all(
                answered[row.event_id] == 1 for row in log if row.type == "request"
            ), log

    try:
        asyncio.run(scenario())
    finally:
        haas.stop()
    assert not haas.panicked()
