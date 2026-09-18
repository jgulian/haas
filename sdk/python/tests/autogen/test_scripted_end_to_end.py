from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import pytest
from haas import Haas
from support.llm import Step, Text, ToolCall, ToolResult, UserMessage
from support.turns import replay, send_turn
from support.vm import read_input


@pytest.mark.containers
@pytest.mark.scripted
@pytest.mark.parametrize(
    "scripted_environment", [[read_input(), read_input()]], indirect=True
)
def test_scripted_two_turn_sessions_have_independent_progress(scripted_environment):
    environment = scripted_environment
    client = Haas(base_url=environment.url)
    barrier = Barrier(2)

    def run(token):
        session = None
        try:
            barrier.wait(timeout=30)
            session = client.sessions.create(archive=environment.archive)
            steps = []
            for turn in range(2):
                steps.extend(
                    [
                        Step(
                            expect=(UserMessage(contains=f"{token} turn {turn}"),),
                            parts=(
                                ToolCall(
                                    name="bash",
                                    arguments={
                                        "command": "cat input.txt",
                                        "description": "Read input",
                                        "workdir": "/workspace",
                                    },
                                    call_id=f"read_{turn}",
                                ),
                            ),
                        ),
                        Step(
                            expect=(
                                ToolResult(
                                    call_id=f"read_{turn}",
                                    contains="Hello from workspace",
                                ),
                            ),
                            parts=(Text(text=f"{token} reply {turn}"),),
                        ),
                    ]
                )
            environment.model.program(
                session.id,
                {
                    "build": steps,
                    "title": [Step(parts=(Text(text="Read input"),), optional=True)],
                },
            )
            batches = []
            for turn in range(2):
                barrier.wait(timeout=60)
                batches.extend(
                    send_turn(session, f"{token} turn {turn}", f"{token} reply {turn}")
                )
            session.stop()
            environment.model.assert_done(session.id)
            history = replay(session)
            assert history[: len(batches)] == batches
            assert (
                sum(
                    event["type"] == "turn_finished"
                    for batch in history
                    for event in batch.events
                )
                == 2
            )
            assert (
                len(
                    [
                        entry
                        for entry in environment.model.status(session.id)["requests"]
                        if entry["agent"] == "build"
                    ]
                )
                == 4
            )
            return session.id, session.thread_id
        except BaseException:
            barrier.abort()
            raise
        finally:
            if session is not None:
                session.stop()

    try:
        with ThreadPoolExecutor(max_workers=2) as workers:
            ids = list(workers.map(run, ["alpha", "beta"]))
        assert len({session for session, _ in ids}) == 2
        assert len({thread for _, thread in ids}) == 2
    finally:
        client.close()
