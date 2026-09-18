import json
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from time import monotonic

import pytest
from haas import Haas
from support.llm import Step, Text, ToolCall, ToolResult, UserMessage
from support.turns import replay, send_turn, workspace_round_trip
from support.vm import round_trip

BACKENDS = [
    pytest.param("scripted", marks=[pytest.mark.containers, pytest.mark.scripted]),
    pytest.param("qemu", marks=[pytest.mark.containers, pytest.mark.qemu]),
]
TOKENS = ("alpha-session-value", "beta-session-value")


@pytest.mark.parametrize("workspace_environment", BACKENDS, indirect=True)
def test_session_executes_tool_and_replays_history(workspace_environment):
    client = Haas(base_url=workspace_environment.url)
    session = None
    stream = None
    try:
        session = client.sessions.create(archive=workspace_environment.archive)
        model = workspace_environment.model
        model.program(
            session.id,
            {
                "build": [
                    Step(
                        expect=(UserMessage(contains="Read input.txt"),),
                        parts=(
                            ToolCall(
                                name="bash",
                                arguments={
                                    "command": "cat input.txt",
                                    "description": "Read input",
                                    "workdir": "/workspace",
                                },
                                call_id="call_read",
                            ),
                        ),
                    ),
                    Step(
                        expect=(
                            ToolResult(
                                call_id="call_read", contains="Hello from workspace"
                            ),
                        ),
                        parts=(Text(text="Finished reading the file."),),
                    ),
                ],
                "title": [Step(parts=(Text(text="Read input file"),), optional=True)],
            },
        )
        session.send("Read input.txt using bash.")
        stream = session.listen()
        batches = []
        for batch in stream:
            batches.append(batch)
            if batch.turn_done:
                break
        else:
            pytest.fail("Stream ended before the turn finished")
        stream.close()

        events = [event for batch in batches for event in batch.events]
        assert any(
            event["type"] == "content_updated"
            and "Finished reading the file." in event["update"]["text"]
            for event in events
        )
        assert any(
            event["type"] == "turn_finished" and event["outcome"]["type"] == "completed"
            for event in events
        )

        requests = [
            entry
            for entry in model.status(session.id)["requests"]
            if entry["agent"] == "build"
        ]
        assert len(requests) == 2
        assert any(
            message["role"] == "tool"
            and "Hello from workspace" in str(message["content"])
            for message in requests[1]["body"]["messages"]
        )

        cursor = session.cursor
        session.stop()
        model.assert_done(session.id)
        stream = session.listen(after=0)
        history = list(stream)
        assert history[: len(batches)] == batches
        stream = session.listen(after=cursor)
        assert all(batch.cursor > cursor for batch in stream)
    finally:
        if stream is not None:
            stream.close()
        try:
            if session is not None:
                session.stop()
        finally:
            client.close()


@pytest.mark.parametrize("workspace_environment", BACKENDS, indirect=True)
@pytest.mark.parametrize("workspace_tools", [round_trip("two-turn-value")])
def test_two_turns_preserve_workspace_and_conversation(workspace_environment):
    client = Haas(base_url=workspace_environment.url)
    session = None
    try:
        session = client.sessions.create(archive=workspace_environment.archive)
        model = workspace_environment.model
        model.program(session.id, workspace_round_trip("two-turn-value"))

        first = send_turn(session, "Store two-turn-value", "Stored two-turn-value.")
        first_cursor = session.cursor
        second = send_turn(session, "Read the stored value", "Read two-turn-value.")
        assert second[0].cursor > first_cursor

        requests = [
            entry
            for entry in model.status(session.id)["requests"]
            if entry["agent"] == "build"
        ]
        assert len(requests) == 4
        # The first request of turn two must carry the previous conversation.
        messages = requests[2]["body"]["messages"]
        assert any(
            message["role"] == "user"
            and "Store two-turn-value" in str(message["content"])
            for message in messages
        )
        assert any(
            message["role"] == "assistant"
            and "Stored two-turn-value." in str(message.get("content"))
            for message in messages
        )

        session.stop()
        model.assert_done(session.id)
        history = replay(session)
        assert history[: len(first + second)] == first + second
        assert (
            sum(
                event["type"] == "turn_finished"
                for batch in history
                for event in batch.events
            )
            == 2
        )
        assert replay(session, after=first_cursor) == [
            batch for batch in history if batch.cursor > first_cursor
        ]
    finally:
        try:
            if session is not None:
                session.stop()
        finally:
            client.close()


@pytest.mark.parametrize("workspace_environment", BACKENDS, indirect=True)
@pytest.mark.parametrize(
    "workspace_tools", [{token: round_trip(token) for token in TOKENS}]
)
def test_concurrent_sessions_keep_workspaces_and_events_isolated(workspace_environment):
    client = Haas(base_url=workspace_environment.url)
    rendezvous = Barrier(2)
    tokens = TOKENS

    def run_session(token):
        session = None
        try:
            rendezvous.wait(timeout=30)
            session = client.sessions.create(archive=workspace_environment.archive)
            model = workspace_environment.model
            model.program(session.id, workspace_round_trip(token))
            rendezvous.wait(timeout=300)

            started = monotonic()
            first = send_turn(session, f"Store {token}", f"Stored {token}.")
            first_cursor = session.cursor
            # Both writes must finish before either read. A shared workspace would
            # therefore return the wrong value to at least one of these sessions.
            rendezvous.wait(timeout=120)
            second = send_turn(session, "Read the stored value", f"Read {token}.")
            finished = monotonic()

            session.stop()
            model.assert_done(session.id)
            status = model.status(session.id)
            requests = [
                entry for entry in status["requests"] if entry["agent"] == "build"
            ]
            assert len(requests) == 4
            assert [entry["step"] for entry in requests] == [0, 1, 2, 3]

            history = replay(session)
            assert history[: len(first + second)] == first + second
            assert replay(session, after=first_cursor) == [
                batch for batch in history if batch.cursor > first_cursor
            ]
            other = next(value for value in tokens if value != token)
            assert other not in json.dumps(requests)
            assert other not in json.dumps(
                [event for batch in history for event in batch.events]
            )
            return session.id, session.thread_id, started, finished
        except BaseException:
            # Release the other worker if setup or a turn fails.
            rendezvous.abort()
            raise
        finally:
            if session is not None:
                session.stop()

    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(run_session, tokens))
        assert len({result[0] for result in results}) == 2
        assert len({result[1] for result in results}) == 2
        assert max(result[2] for result in results) < min(
            result[3] for result in results
        )
    finally:
        client.close()
