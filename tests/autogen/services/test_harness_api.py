"""Harness submission owns execution independently of listeners."""

import threading
from contextlib import aclosing
from unittest.mock import Mock
import httpx
import pytest
from src.harness_worker.api import create_app
from src.harness_worker.harnesses.base import Harness, HarnessEvent
from src.sdk.client import _events
from src.shared.server import serve


@pytest.mark.anyio
async def test_buffer_resume_busy_and_multiple_turns():
    harness = Mock(spec=Harness)
    release = threading.Event()

    def stream(session_id, message):
        yield HarnessEvent("text", session_id, {"message": message})
        release.wait(5)
        yield HarnessEvent("done", session_id, {})

    harness.send_message.side_effect = stream
    with serve(create_app(harness)) as url:
        async with httpx.AsyncClient(base_url=url, timeout=10) as client:
            assert (await client.put("/workspaces/s")).status_code == 204
            assert (
                await client.post("/sessions/s/messages", json={"message": "one"})
            ).status_code == 202
            assert (
                await client.post("/sessions/s/messages", json={"message": "busy"})
            ).status_code == 409
            async with client.stream("GET", "/sessions/s/events") as response:
                async with aclosing(_events(response)) as events:
                    first = await anext(events)
                    assert first.id == 1
            # Closing a listener did not close or abort the harness turn.
            release.set()
            async with client.stream("GET", "/sessions/s/events?after=1") as response:
                async with aclosing(_events(response)) as events:
                    done = await anext(events)
                    assert done.id == 2 and done.type == "turn.done"
                    assert (
                        await client.post(
                            "/sessions/s/messages", json={"message": "two"}
                        )
                    ).status_code == 202
                    assert (await anext(events)).id == 3
                    assert (await anext(events)).id == 4
            assert (await client.get("/sessions/s/events?after=99")).status_code == 409
            assert (await client.get("/sessions/s/events?after=-1")).status_code == 422
            assert (await client.delete("/workspaces/s")).status_code == 204
            assert (await client.get("/sessions/s/events")).status_code == 404
    harness.delete_session.assert_called_once_with("s")
