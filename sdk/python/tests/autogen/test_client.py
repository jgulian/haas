import asyncio
import json
import time
from pathlib import Path

import psycopg
import pytest
from haas import (
    ApiUnavailable,
    Conflict,
    Consistency,
    Gpu,
    Haas,
    HaasError,
    InvalidRequest,
    NotFound,
    Recipe,
    ResourcesConfig,
    ToolContext,
    tool,
)
from support.common import run


def rows_of(thread_log):
    return [(row.type, row.data) for row in thread_log.rows]


def test_calls_map_errors_and_store_what_they_send(server, tmp_path):
    archive = tmp_path / "repo.tar.gz"
    archive.write_bytes(b"archive")

    async def scenario():
        async with Haas(server.url, poll_interval=0.05) as haas:
            workspace = await haas.create_workspace(
                archive,
                setup="true",
                consistency=Consistency(model=True),
                resources=ResourcesConfig(cpus=4, memory_mib=4096),
            )
            await haas.create_workspace(
                resources=ResourcesConfig(gpu=Gpu(kind="nvidia-l4", count=1))
            )

            @tool
            async def lookup(ctx: ToolContext, ticket: str) -> str:
                """Read a ticket."""
                return ticket

            with pytest.raises(InvalidRequest):
                await workspace.create_thread(model="gpt-5", tools=[lookup, lookup])
            with pytest.raises(InvalidRequest):
                await workspace.create_thread(
                    model="gpt-5", harness_options={"temperature": "0"}
                )
            with pytest.raises(InvalidRequest):
                await workspace.create_thread(
                    model="gpt-5",
                    model_calls="nobody",  # pyright: ignore[reportArgumentType]
                )
            await workspace.create_thread(model="gpt-5", model_calls="harness")
            thread = await workspace.create_thread(
                model="gpt-5",
                harness="codex",
                tools=[lookup],
                harness_options={"reasoning_effort": "high", "name": "Ada"},
            )
            await thread.send("hi")
            await thread.interrupt()
            log = await thread.read()
            assert rows_of(log) == [
                (
                    "response",
                    {
                        "type": "user_message",
                        "text": "hi",
                        "idempotency_key": log.rows[0].data["idempotency_key"],
                    },
                ),
                (
                    "response",
                    {
                        "type": "interrupt",
                        "idempotency_key": log.rows[1].data["idempotency_key"],
                    },
                ),
            ]

            with pytest.raises(NotFound):
                await haas.thread(999).send("hi")
            await thread.delete()
            await thread.delete()
            with pytest.raises(Conflict):
                await thread.send("hi")
            await workspace.delete()
            with pytest.raises(Conflict):
                await workspace.create_thread(model="gpt-5")

    run(scenario)
    # The API exposes neither workspaces nor threads, so their rows are read directly.
    with psycopg.connect(server.database) as database:
        workspaces = database.execute(
            "SELECT setup, device_config, model_consistency, external_tool_consistency, "
            "workspace_consistency, artifact_pointer FROM workspaces ORDER BY id"
        ).fetchall()
        threads = database.execute(
            "SELECT harness, available_tools, metadata FROM threads ORDER BY id"
        ).fetchall()
    no_network = {
        "network": {"allow": None, "deny": []},
        "hibernation": {},
        "codex_exec_server": {},
    }
    [(setup, device, model, tool_, work, pointer), second] = workspaces
    assert (setup, device, model, tool_, work) == (
        "true",
        {
            "resources": {"cpus": 4, "memory_mib": 4096},
            "gpu": None,
            "capabilities": no_network,
        },
        1,
        0,
        0,
    )
    assert (server.store / pointer).read_bytes() == b"archive"
    assert second[1] == {
        "resources": {"cpus": 1, "memory_mib": 4096},
        "gpu": {"kind": "nvidia-l4", "count": 1},
        "capabilities": no_network,
    }
    assert threads == [
        (
            "codex",
            [],
            {
                "model": "gpt-5",
                "depth": 0,
                "model_calls": {"harness": {"endpoint": "standard"}},
            },
        ),
        (
            "codex",
            [
                {
                    "name": "lookup",
                    "description": "Read a ticket.",
                    "parameters": {
                        "type": "object",
                        "title": "lookup",
                        "properties": {"ticket": {"title": "Ticket", "type": "string"}},
                        "required": ["ticket"],
                    },
                }
            ],
            {"model": "gpt-5", "name": "Ada", "reasoning_effort": "high", "depth": 0},
        ),
    ]


def test_idempotency_keys_create_and_send_once_across_restarts(server, tmp_path):
    state = tmp_path / "agent.json"
    archive = tmp_path / "repo.tar.gz"
    archive.write_bytes(b"archive")

    async def first_run():
        async with Haas(server.url, poll_interval=0.05, state=state) as haas:
            workspace = await haas.create_workspace(archive, idempotency_key="repo")
            thread = await workspace.create_thread(
                model="gpt-5", idempotency_key="main"
            )
            message = await thread.send("hi", idempotency_key="hi-1")
            assert await thread.send("hi", idempotency_key="hi-1") == message
            return workspace.id, thread.id, message

    workspace_id, thread_id, message = run(first_run)
    saved = json.loads(state.read_text())["idempotency_keys"]
    assert saved["workspaces"] == {"repo": workspace_id}
    assert saved["messages"] == {f"{thread_id}/hi-1": message}

    async def restarted_while_the_api_is_down():
        # Saved keys return without calling the API, so there's nothing to upload again.
        async with Haas(
            server.url, poll_interval=0.05, state=state, give_up_after=0
        ) as haas:
            workspace = await haas.create_workspace(archive, idempotency_key="repo")
            thread = await workspace.create_thread(
                model="gpt-5", idempotency_key="main"
            )
            assert (workspace.id, thread.id) == (workspace_id, thread_id)
            assert await thread.send("hi", idempotency_key="hi-1") == message

    server.stop()
    run(restarted_while_the_api_is_down)
    server.start()

    async def forgotten_state():
        # Without the state file, the server's keys and the log still prevent repeats.
        async with Haas(server.url, poll_interval=0.05) as haas:
            workspace = await haas.create_workspace(archive, idempotency_key="repo")
            thread = await workspace.create_thread(
                model="gpt-5", idempotency_key="main"
            )
            assert (workspace.id, thread.id) == (workspace_id, thread_id)
            assert await thread.send("hi", idempotency_key="hi-1") == message
            assert len((await thread.read()).rows) == 1

    run(forgotten_state)
    assert list((Path(server.store) / "archives").iterdir()) != []
    assert len(list((Path(server.store) / "archives").iterdir())) == 1


def test_the_url_comes_from_the_argument_or_haas_url(monkeypatch):
    monkeypatch.delenv("HAAS_URL", raising=False)
    with pytest.raises(HaasError, match="HAAS_URL"):
        Haas()

    async def scenario():
        monkeypatch.setenv("HAAS_URL", "http://127.0.0.1:1/")
        async with Haas() as haas:
            assert haas.base_url == "http://127.0.0.1:1"
        async with Haas("http://127.0.0.1:2") as haas:
            assert haas.base_url == "http://127.0.0.1:2"

    run(scenario)


def test_a_state_file_is_used_by_one_client_at_a_time(server, tmp_path):
    async def scenario():
        async with Haas(
            server.url, poll_interval=0.05, state=tmp_path / "agent.json"
        ) as haas:
            await haas.create_workspace(idempotency_key="repo")
            with pytest.raises(HaasError, match="Another process"):
                Haas(server.url, poll_interval=0.05, state=tmp_path / "agent.json")
        async with Haas(server.url, poll_interval=0.05, state=tmp_path / "agent.json"):
            pass
        with pytest.raises(HaasError, match="belongs to"):
            Haas("http://127.0.0.1:1", state=tmp_path / "agent.json")

    run(scenario)


def test_follow_resumes_after_the_last_consumed_row(server, harness, tmp_path):
    state = tmp_path / "agent.json"

    async def first_run():
        async with Haas(server.url, poll_interval=0.05, state=state) as haas:
            thread = await (await haas.create_workspace()).create_thread(model="gpt-5")
            for text in ["one", "two", "three"]:
                await thread.send(text)
            rows = thread.follow()
            assert (await anext(rows)).data["text"] == "one"
            assert (await anext(rows)).data["text"] == "two"
            # The program dies while handling "two", which it hasn't finished.
            await rows.aclose()
            return thread.id

    thread_id = run(first_run)

    async def restarted():
        async with Haas(server.url, poll_interval=0.05, state=state) as haas:
            thread = haas.thread(thread_id)
            rows = thread.follow()
            assert (await anext(rows)).data["text"] == "two"
            await rows.aclose()
            replay = thread.follow(replay=True)
            assert (await anext(replay)).data["text"] == "one"
            await replay.aclose()

            marker = harness.rollback(thread_id, 2)
            rows = thread.follow(after=1)
            rollback = await anext(rows)
            assert rollback.event_id == marker
            assert rollback.rolled_back == range(2, 4)
            await rows.aclose()

    run(restarted)


def test_calls_wait_out_an_api_restart_and_give_up_when_told(server):
    async def scenario():
        async with Haas(server.url, poll_interval=0.05) as haas:
            thread = await (await haas.create_workspace()).create_thread(model="gpt-5")
            server.stop()
            restart = asyncio.create_task(asyncio.to_thread(restart_later, server))
            message = await thread.send("sent during the outage")
            await restart
            assert [row.event_id for row in (await thread.read()).rows] == [message]

        server.stop()
        async with Haas(server.url, poll_interval=0.05, give_up_after=0.5) as haas:
            with pytest.raises(ApiUnavailable):
                await haas.create_workspace()

    run(scenario)


def restart_later(server):
    time.sleep(1)
    server.start()


def test_a_workspace_stores_the_image_it_asks_for(server):
    async def scenario():
        async with Haas(server.url, poll_interval=0.05) as haas:
            await haas.create_workspace()
            await haas.create_workspace(
                image=Recipe(base="ubuntu-26.04", packages=["jq"], script="true")
            )

    run(scenario)
    with psycopg.connect(server.database) as database:
        images = [
            row[0]
            for row in database.execute("SELECT image FROM workspaces ORDER BY id")
        ]
    assert images[0] is None
    assert images[1] == {
        "base": "ubuntu-26.04",
        "packages": ["jq"],
        "script": "true",
    }
