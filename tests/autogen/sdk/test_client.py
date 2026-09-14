"""Cursor resumption, protocol failures, and SDK lifecycle."""

import asyncio
from contextlib import aclosing
import json
import httpx
import pytest
from fastapi import FastAPI, Response
from fastapi.responses import StreamingResponse
from src.sdk import Client, StreamError
from src.shared.server import serve

pytestmark = pytest.mark.anyio


@pytest.fixture
def coordinator():
    app = FastAPI()
    state = {"deleted": [], "messages": [], "frames": [], "after": [], "status": 202}

    @app.post("/sessions", status_code=201)
    def create(body: dict):
        return {"session_id": "1"}

    @app.post("/sessions/{session_id}/messages")
    def message(session_id: str, body: dict):
        state["messages"].append(body)
        return Response(status_code=state["status"])

    @app.get("/sessions/{session_id}/events")
    def events(session_id: str, after: int = 0):
        state["after"].append(after)
        return StreamingResponse(iter(state["frames"]), media_type="text/event-stream")

    @app.delete("/sessions/{session_id}", status_code=204)
    def delete(session_id: str):
        state["deleted"].append(session_id)
        return Response(status_code=204)

    with serve(app) as url:
        yield Client(url), state


def frame(id: int, kind: str = "text") -> bytes:
    return (
        "data: "
        + json.dumps({"id": id, "type": kind, "session_id": "1", "data": {}})
        + "\n\n"
    ).encode()


async def test_resume_deduplicates_and_sends_cursor(coordinator):
    client, state = coordinator
    async with client.session(model="main") as session:
        await session.send_message("hello")
        state["frames"] = [frame(1), frame(2)]
        async with aclosing(session.listen()) as listener:
            assert (await anext(listener)).id == 1
        assert session.cursor == 1
        # Include a duplicate to verify the SDK also guards against redelivery.
        state["frames"] = [frame(1), frame(2, "turn.done")]
        async with aclosing(session.listen()) as listener:
            assert (await anext(listener)).id == 2
        assert session.cursor == 2
        assert state["after"] == [0, 1]
        await session.send_message("another turn")
        assert len(state["messages"]) == 2
    assert state["deleted"] == ["1"]


@pytest.mark.parametrize(
    "frames,match,cursor",
    [
        ([frame(1, "error")], "Turn failed", 1),
        ([frame(2)], "gap", 0),
        ([], "disconnected", 0),
    ],
)
async def test_stream_errors(coordinator, frames, match, cursor):
    client, state = coordinator
    state["frames"] = frames
    async with client.session(model="main") as session:
        with pytest.raises(StreamError, match=match):
            async for _ in session.listen():
                pass
        assert session.cursor == cursor
    assert state["deleted"] == ["1"]


async def test_busy_and_closed_session(coordinator):
    client, state = coordinator
    state["status"] = 409
    async with client.session(model="main") as session:
        with pytest.raises(httpx.HTTPStatusError):
            await session.send_message("hello")
    with pytest.raises(RuntimeError, match="closed"):
        await session.send_message("late")
    with pytest.raises(RuntimeError, match="closed"):
        await anext(session.listen())
    assert state["deleted"] == ["1"]


async def test_cancellation_deletes_session(coordinator):
    client, state = coordinator
    ready = asyncio.Event()

    async def run():
        async with client.session(model="main"):
            ready.set()
            await asyncio.Event().wait()

    task = asyncio.create_task(run())
    await ready.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert state["deleted"] == ["1"]
