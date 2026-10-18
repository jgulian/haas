"""A workspace's tunnel end to end: a real API and workspace service, with the harness mocked
on the database, and the SDK holding the tunnel."""

import asyncio
import contextlib
from pathlib import Path
from typing import Any

from haas import Haas, NetworkConfig, Stream
from sim.api import Row
from sim.database import Database
from sim.diagram import Diagram, Recorded
from sim.process import Process

ROOT = Path(__file__).resolve().parents[2]
TUNNEL = ROOT / "src/workspace/tunnel.rs"

ROUTE = "10.0.0.5:9418"
HANDLED = "10.0.0.6:6817"
UNANSWERED = "10.0.0.7:5432"


def shell(script: str) -> dict[str, Any]:
    return {
        "type": "workspace",
        "tool": "shell",
        "argv": ["sh", "-c", script],
        "workdir": "/workspace",
        "after_exit": "kill_group_on_failure",
        "native": None,
    }


async def run_shell(database: Database, thread: int, script: str) -> dict[str, Any]:
    [request] = database.commit(thread, [("workspace", shell(script))])
    while True:
        answers: dict[int | None, Row] = {
            row.responds_to: row for row in database.log(thread)
        }
        if request in answers:
            return answers[request].data["result"]["command"]
        await asyncio.sleep(0.5)


async def serve_pong(
    reader: asyncio.StreamReader, writer: asyncio.StreamWriter
) -> None:
    line = await reader.readline()
    writer.write(b"pong " + line)
    await writer.drain()
    writer.close()


async def handle(stream: Stream) -> None:
    assert stream.destination == HANDLED
    data = await stream.read()
    await stream.write(b"handled " + data)
    await stream.finish()
    await read_to_end(stream)


async def read_to_end(stream: Any) -> bytes:
    received = b""
    while data := await stream.read():
        received += data
    return received


def test_the_guest_and_the_sdk_connect_both_ways_through_the_tunnel(
    tmp_path: Path, database_url: str
):
    api = Process.service("api", "api", tmp_path, database_url)
    workspace_service = Process.service(
        "workspace", "workspace", tmp_path, database_url
    )
    api.start()
    workspace_service.start()
    database = Database(api.database)

    async def run() -> tuple[Any, ...]:
        server = await asyncio.start_server(serve_pong, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        async with server, Haas(api.url) as haas:
            workspace = await haas.create_workspace(
                network=NetworkConfig(routes=[ROUTE, HANDLED, UNANSWERED])
            )
            thread = database.create_thread(
                workspace.id, harness="codex", model="test-model"
            )
            routes = {ROUTE: f"127.0.0.1:{port}", HANDLED: handle}
            tunnel = workspace.tunnel(routes=routes)
            holding = asyncio.create_task(tunnel.hold())
            # The guest retries until the tunnel's control connection reaches its VM's
            # relay, which starts with the VM.
            out = await run_shell(
                database,
                thread,
                "for i in $(seq 60); do "
                "echo ping | nc 10.0.0.5 9418 && exit 0; sleep 1; done; exit 1",
            )
            handled = await run_shell(database, thread, "echo ping | nc 10.0.0.6 6817")
            started = asyncio.get_running_loop().time()
            unanswered = await run_shell(
                database, thread, "echo ping | nc 10.0.0.7 5432"
            )
            # Reset at once, well before an unopened stream times out.
            assert asyncio.get_running_loop().time() - started < 5
            await run_shell(
                database,
                thread,
                "(echo hello | nc -l -p 3000 > /tmp/got) > /dev/null 2>&1 &",
            )
            # The listener may not be up yet when the shell returns.
            while True:
                stream = await tunnel.connect(3000)
                try:
                    await stream.write(b"hi\n")
                    await stream.finish()
                    received = await read_to_end(stream)
                    await stream.close()
                    break
                except ConnectionResetError:
                    await stream.close()
                    await asyncio.sleep(0.5)
            got = await run_shell(database, thread, "cat /tmp/got")
            holding.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await holding
        return out, handled, unanswered, received, got

    try:
        out, handled, unanswered, received, got = asyncio.run(
            asyncio.wait_for(run(), 600)
        )
    finally:
        api.stop()
        workspace_service.stop()
    assert not api.panicked()
    assert not workspace_service.panicked()
    assert (out["exit_code"], out["output"]) == (0, "pong ping\n")
    assert (handled["exit_code"], handled["output"]) == (0, "handled ping\n")
    assert unanswered["output"] == ""
    assert received == b"hello\n"
    assert got["output"] == "hi\n"
    recorded = Recorded.in_trace(api.trace, "api") + Recorded.in_trace(
        workspace_service.trace, "workspace"
    )
    for title in [
        "Advertising this listener on each workspace",
        "Holding a workspace's tunnel",
        "Each connection the guest opens to a routed address",
        "Each connection the client opens into the guest",
    ]:
        Diagram.in_docs(TUNNEL, title).check(recorded)
