import asyncio
import uuid
from datetime import UTC, datetime

import httpx
import pytest
from haas import CommandTime, Conflict, Haas, HaasError, NotFound, VmUsage


async def next_request(harness, thread_id):
    """Waits for the thread's one unanswered workspace request."""
    while not (requests := harness.workspace_requests(thread_id)):
        await asyncio.sleep(0.05)
    [request] = requests
    return request


def stored_file(server, data):
    """Puts `data` in the file store as the workspace would, and returns its key."""
    key = f"files/{uuid.uuid4()}"
    path = server.store / key
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    return key


async def thread_with_workspace(haas):
    workspace = await haas.create_workspace()
    return await workspace.create_thread(model="gpt-5")


def test_reads_writes_snapshots_and_the_clock_are_client_workspace_requests(
    server, harness, tmp_path
):
    async def scenario():
        async with Haas(server.url, poll_interval=0.05) as haas:
            thread = await thread_with_workspace(haas)
            workspace = thread.workspace

            write = asyncio.create_task(workspace.write("notes/a.md", b"\x00hello"))
            event_id, data, issuer = await next_request(harness, thread.id)
            assert (data["tool"], data["path"], issuer) == (
                "write_file",
                "notes/a.md",
                "client",
            )
            assert (server.store / data["key"]).read_bytes() == b"\x00hello"
            harness.answer_workspace(thread.id, event_id, {"written": None})
            await write

            read = asyncio.create_task(workspace.read("notes/a.md"))
            event_id, data, _ = await next_request(harness, thread.id)
            assert data == {
                "type": "workspace",
                "tool": "read_file",
                "path": "notes/a.md",
            }
            key = stored_file(server, b"\x00hello")
            harness.answer_workspace(
                thread.id, event_id, {"file": {"key": key, "size": 6}}
            )
            assert await read == b"\x00hello"

            saved = tmp_path / "snapshot.tar.gz"
            snapshot = asyncio.create_task(
                workspace.snapshot(include=["src"], exclude=["*.log"], save_to=saved)
            )
            event_id, data, _ = await next_request(harness, thread.id)
            assert (data["include"], data["exclude"]) == (["src"], ["*.log"])
            key = stored_file(server, b"tarball")
            harness.answer_workspace(
                thread.id, event_id, {"file": {"key": key, "size": 7}}
            )
            assert await snapshot is None
            assert saved.read_bytes() == b"tarball"

            clock = asyncio.create_task(workspace.clock())
            event_id, data, _ = await next_request(harness, thread.id)
            assert data == {"type": "workspace", "tool": "clock"}
            harness.answer_workspace(thread.id, event_id, {"clock": 1790794175829})
            assert await clock == datetime(2026, 9, 30, 18, 49, 35, 829000, tzinfo=UTC)

            missing = asyncio.create_task(workspace.read("missing.txt"))
            event_id, _, _ = await next_request(harness, thread.id)
            harness.answer_workspace(thread.id, event_id, {"file_error": "missing"})
            with pytest.raises(HaasError, match="read_file failed: missing"):
                await missing

    asyncio.run(scenario())


def test_a_rollback_that_undoes_the_request_raises(server, harness):
    async def scenario():
        async with Haas(server.url, poll_interval=0.05) as haas:
            thread = await thread_with_workspace(haas)
            read = asyncio.create_task(thread.workspace.read("a.txt"))
            event_id, _, _ = await next_request(harness, thread.id)
            harness.rollback(thread.id, event_id)
            with pytest.raises(HaasError, match="rollback"):
                await read

    asyncio.run(scenario())


def test_the_route_takes_only_file_work_and_not_mid_step(server, harness):
    async def scenario():
        async with Haas(server.url, poll_interval=0.05) as haas:
            thread = await thread_with_workspace(haas)
            async with httpx.AsyncClient(base_url=server.url) as http:
                shell = await http.post(
                    f"/threads/{thread.id}/workspace",
                    json={
                        "tool": "shell",
                        "argv": ["ls"],
                        "workdir": "/workspace",
                        "after_exit": "kill_group",
                    },
                )
                assert shell.status_code == 400
                forged = await http.post(
                    f"/threads/{thread.id}/workspace",
                    json={
                        "tool": "write_file",
                        "path": "a",
                        "key": "workspaces/1/saves/manifest.json",
                    },
                )
                assert forged.status_code == 400
                unknown = await http.get(f"/files/{uuid.uuid4()}")
                assert unknown.status_code == 404

            harness.hold(thread.id)
            with pytest.raises(Conflict):
                await thread.workspace.read("a.txt")
            assert harness.workspace_requests(thread.id) == []

            with pytest.raises(HaasError, match="bound"):
                await haas.workspace(1).read("a.txt")

    asyncio.run(scenario())


def test_command_time_is_the_newest_surviving_workspace_answer(server, harness):
    async def scenario():
        async with Haas(server.url, poll_interval=0.05) as haas:
            thread = await thread_with_workspace(haas)
            assert await thread.command_time() == 0

            answered = []
            for total_ms in [1200, 3400]:
                clock = asyncio.create_task(thread.workspace.clock())
                event_id, _, _ = await next_request(harness, thread.id)
                answered.append(
                    harness.answer_workspace(
                        thread.id, event_id, {"clock": 1790794175829}, total_ms
                    )
                )
                await clock
            log = await thread.read()
            assert [row.command_time for row in log.rows if row.command_time] == [
                CommandTime(step_ms=0, total_ms=1200),
                CommandTime(step_ms=0, total_ms=3400),
            ]
            assert await thread.command_time() == 3400

            harness.rollback(thread.id, answered[1])
            assert await thread.command_time() == 1200

    asyncio.run(scenario())


def test_a_workspace_reports_its_vm_usage(server, harness):
    async def scenario():
        async with Haas(server.url, poll_interval=0.05) as haas:
            thread = await thread_with_workspace(haas)
            workspace = thread.workspace
            assert await workspace.vm_usage() == VmUsage(
                cpu_ms=0,
                cpu_stall_ms=0,
                memory_stall_ms=0,
                io_stall_ms=0,
                memory_peak_bytes=0,
            )

            usage = VmUsage(
                cpu_ms=1500,
                cpu_stall_ms=20,
                memory_stall_ms=3,
                io_stall_ms=7,
                memory_peak_bytes=268435456,
            )
            harness.set_vm_usage(workspace.id, usage)
            assert await workspace.vm_usage() == usage

            with pytest.raises(NotFound):
                await haas.workspace(workspace.id + 1000).vm_usage()

    asyncio.run(scenario())
