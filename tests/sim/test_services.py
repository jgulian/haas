"""One real service per test, with the other two mocked on the database."""

import asyncio
from pathlib import Path
from typing import Any

import pytest
from sim import answers
from sim.api import Api, Row
from sim.database import Database, clock, metadata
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

METADATA_REQUEST = {"type": "workspace", "tool": "metadata", "native": None}
FINISHED = {"type": "turn_finished", "outcome": {"type": "completed"}}


async def wait_for_turn(database: Database, thread: int) -> list[Row]:
    while True:
        rows = database.log(thread)
        if any(row.event == FINISHED for row in rows):
            return rows
        await asyncio.sleep(0.1)


def test_the_api_serves_a_turn_that_a_mocked_harness_and_workspace_write(
    tmp_path: Path,
):
    process = Process.service("api", "api", tmp_path)
    process.start()
    database = Database(process.database)

    async def run():
        async with Api(process.url) as api:
            workspace = await api.create_workspace()
            thread = await api.create_thread(
                workspace, harness="codex", model="test-model", tools=[ECHO]
            )
            message = await api.send(thread, "Echo hello")
            async with api.responder([workspace]) as responder:
                database.commit(thread, [("workspace", METADATA_REQUEST)])
                await database.answer(thread, ["workspace"], metadata())

                [model] = database.commit(
                    thread, [("model", {"type": "model", "body": {}, "native": None})]
                )
                request = await responder.next()
                assert (request.target, request.request_id) == ("model", model)
                calls = answers.calls("r1", ("call_1", "echo", {"text": "hello"}))
                assert (await responder.answer(request, calls))["type"] == "accepted"

                call = {
                    "type": "client",
                    "name": "echo",
                    "arguments": {"text": "hello"},
                    "native": "call_1",
                }
                [client] = database.commit(thread, [("client", call)])
                request = await responder.next()
                assert (request.request_id, request.data["arguments"]) == (
                    client,
                    {"text": "hello"},
                )
                reply = await responder.answer(request, answers.output("hello"))
                assert reply["type"] == "accepted"

                database.commit(thread, [(None, {"event": FINISHED, "native": None})])
            rows = await api.finish_turn(thread, message)
            assert rows[-1].event == FINISHED
            assert await api.log(thread) == database.log(thread)

    try:
        asyncio.run(asyncio.wait_for(run(), 120))
    finally:
        process.stop()
    assert not process.panicked()


@pytest.mark.parametrize("harness", ["codex", "opencode"])
def test_the_harness_manager_runs_a_turn_with_a_mocked_api_and_workspace(
    tmp_path: Path, harness: str
):
    process = Process.service("harness", "harness", tmp_path)
    process.start()
    database = Database(process.database)

    async def run():
        await database.wait_for_schema()
        workspace = database.create_workspace()
        thread = database.create_thread(
            workspace, harness=harness, model="gpt-5.1-codex", tools=[ECHO]
        )
        database.append(thread, {"type": "user_message", "text": "Echo hello"})
        # The harness asks for the metadata, then the clock, before its first turn.
        await database.answer(thread, ["workspace"], metadata())
        await database.answer(thread, ["workspace"], clock())
        await database.answer(
            thread,
            ["model"],
            answers.calls("r1", ("call_1", "echo", {"text": "hello"})),
        )
        client = await database.answer(thread, ["client"], answers.output("hello"))
        assert client.data["arguments"] == {"text": "hello"}
        model = await database.answer(thread, ["model"], answers.text("r2", "Done."))
        items: list[dict[str, Any]] = model.data["body"]["input"]
        assert any(item.get("type") == "function_call_output" for item in items)
        await wait_for_turn(database, thread)

    try:
        asyncio.run(asyncio.wait_for(run(), 300))
    finally:
        process.stop()
    assert not process.panicked()


def test_the_workspace_service_answers_a_mocked_harness(tmp_path: Path):
    process = Process.service("workspace", "workspace", tmp_path)
    process.start()
    database = Database(process.database)

    async def run() -> list[Row]:
        await database.wait_for_schema()
        workspace = database.create_workspace()
        thread = database.create_thread(workspace, harness="codex", model="test-model")
        shell = {
            "type": "workspace",
            "tool": "shell",
            "argv": ["echo", "hello"],
            "workdir": "/workspace",
            "after_exit": "kill_group",
            "native": None,
        }
        requests = database.commit(
            thread, [("workspace", METADATA_REQUEST), ("workspace", shell)]
        )
        while True:
            answers = {row.responds_to: row for row in database.log(thread)}
            if all(request in answers for request in requests):
                return [answers[request] for request in requests]
            await asyncio.sleep(0.5)

    try:
        meta, command = asyncio.run(asyncio.wait_for(run(), 600))
    finally:
        process.stop()
    assert not process.panicked()
    assert meta.data["result"]["metadata"]["directory"] == "/workspace"
    assert command.data["result"]["command"]["output"] == "hello\n"
    assert command.data["result"]["command"]["exit_code"] == 0
