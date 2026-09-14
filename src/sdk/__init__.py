"""Async Python SDK for a HaaS coordinator.

    from contextlib import aclosing

    client = Client("http://127.0.0.1:8787")
    async with client.session(model="my-model") as session:
        await session.send_message("Explain this repository")
        async with aclosing(session.listen()) as events:
            async for event in events:
                print(session.id, event.type, event.data)
                if event.type == "turn.done":
                    break

Each context owns one session, its event cursor, and HTTP connections. Context exit
closes the stream and deletes the session. Run contexts concurrently with asyncio.
listen() follows events across turns, starting after session.cursor. The cursor
advances before yielding an event. Reopen listen() after a disconnect to resume;
there are no automatic retries. Close a listener before opening another.
HTTP failures raise httpx.HTTPStatusError; failed turns/disconnects raise StreamError.
"""

from src.shared.models import BwrapOptions, DockerOptions, MockOptions
from .client import Client, Event, Session, StreamError

__all__ = [
    "BwrapOptions",
    "Client",
    "DockerOptions",
    "Event",
    "MockOptions",
    "Session",
    "StreamError",
]
