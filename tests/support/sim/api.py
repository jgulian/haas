"""A small client for HaaS's HTTP API and responder websocket that speaks the wire protocol
directly, so a test controls every message: what it sends, and when, or whether, each request
is answered. Start at Api; answers go through Responder."""

import asyncio
import json
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass
from typing import Any, Self, TypeVar

import httpx
from websockets.asyncio.client import ClientConnection, connect

T = TypeVar("T")

# How long `finish_turn` waits before reading the log again when nothing new arrived.
POLL_INTERVAL = 0.1


@dataclass(frozen=True)
class Row:
    """One row of a thread's log, as `GET /threads/{id}/log` returns it."""

    event_id: int
    type: str
    target: str | None
    responds_to: int | None
    data: Any

    @property
    def event(self) -> dict[str, Any] | None:
        """The harness event a `log` row carries, such as `turn_finished`."""
        if self.type == "log" and isinstance(self.data, dict):
            return self.data.get("event")
        return None


@dataclass(frozen=True)
class Request:
    """A model or client request the responder websocket delivered."""

    workspace_id: int
    thread_id: int
    request_id: int
    target: str
    data: Any


class Api:
    """The HTTP API of one HaaS process. Use it as an async context manager."""

    def __init__(self, url: str) -> None:
        self.url = url
        self._http = httpx.AsyncClient(base_url=url, timeout=120)

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self._http.aclose()

    async def create_workspace(self, consistency: dict[str, bool] | None = None) -> int:
        config = {"consistency": consistency or {}}
        files = {"config": (None, json.dumps(config), "application/json")}
        return (await self._post("/workspaces", files=files))["workspace_id"]

    async def create_thread(
        self,
        workspace: int,
        *,
        harness: str,
        model: str,
        tools: Iterable[dict[str, Any]] = (),
    ) -> int:
        body = {
            "workspace_id": workspace,
            "harness": harness,
            "system_prompt": None,
            "tools": list(tools),
            "metadata": {"model": model},
        }
        return (await self._post("/threads", json=body))["thread_id"]

    async def send(self, thread: int, text: str) -> int:
        """Sends a user message; returns its event ID."""
        body = {"text": text}
        return (await self._post(f"/threads/{thread}/messages", json=body))["event_id"]

    async def read(self, thread: int, after: int = 0) -> list[Row]:
        """Rows after `after`, none when the log has nothing newer."""
        response = await self._http.get(
            f"/threads/{thread}/log", params={"after": after, "limit": 1000}
        )
        response.raise_for_status()
        return [Row(**row) for row in response.json()["rows"]]

    async def log(self, thread: int) -> list[Row]:
        """Every row in the thread's log as it stands now."""
        rows: list[Row] = []
        while page := await self.read(thread, rows[-1].event_id if rows else 0):
            rows += page
        return rows

    async def finish_turn(self, thread: int, after: int) -> list[Row]:
        """The thread's rows after `after`, through the turn_finished event that ends the
        turn. Waits as long as the turn takes."""
        rows: list[Row] = []
        while True:
            page = await self.read(thread, after)
            for row in page:
                rows.append(row)
                after = row.event_id
                if row.event is not None and row.event.get("type") == "turn_finished":
                    return rows
            if not page:
                await asyncio.sleep(POLL_INTERVAL)

    def responder(
        self, workspaces: Iterable[int], targets: Iterable[str] = ("model", "client")
    ) -> "Responder":
        return Responder(self.url, list(workspaces), list(targets))

    async def _post(self, path: str, **kwargs: Any) -> Any:
        response = await self._http.post(path, **kwargs)
        response.raise_for_status()
        return response.json()


class Responder:
    """One responder websocket, subscribed to some workspaces' requests. Use it as an async
    context manager. Nothing is answered until the test calls answer() or serve().

    Assumptions: no newer responder takes the workspaces, and the connection stays up.
    """

    def __init__(self, url: str, workspaces: list[int], targets: list[str]) -> None:
        self._url = url.replace("http", "ws", 1) + "/responder"
        self._subscribe = {
            "type": "subscribe",
            "workspaces": workspaces,
            "targets": targets,
        }
        self._socket: ClientConnection | None = None
        self._reader: asyncio.Task[None] | None = None
        self._requests: asyncio.Queue[Request] = asyncio.Queue()
        self._replies: dict[tuple[int, int], asyncio.Future[dict[str, Any]]] = {}

    async def __aenter__(self) -> Self:
        socket = await connect(self._url)
        await socket.send(json.dumps(self._subscribe))
        reply = json.loads(await socket.recv())
        assert reply["type"] == "subscribed", reply
        self._socket = socket
        self._reader = asyncio.create_task(self._read(socket))
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        assert self._socket is not None and self._reader is not None
        self._reader.cancel()
        await self._socket.close()

    async def next(self) -> Request:
        """The next request the server delivered. Raises if the connection has closed."""
        assert self._reader is not None
        request = asyncio.ensure_future(self._requests.get())
        await asyncio.wait({request, self._reader}, return_when=asyncio.FIRST_COMPLETED)
        if not request.done():
            request.cancel()
            self._reader.result()
            raise ConnectionError("The responder connection closed")
        return request.result()

    async def answer(self, request: Request, data: Any) -> dict[str, Any]:
        """Sends an answer and returns the server's reply: `accepted` or `rejected`."""
        assert self._socket is not None
        reply = asyncio.get_running_loop().create_future()
        self._replies[(request.thread_id, request.request_id)] = reply
        message = {
            "type": "answer",
            "thread_id": request.thread_id,
            "request_id": request.request_id,
            "data": data,
        }
        await self._socket.send(json.dumps(message))
        return await reply

    async def serve(
        self, handle: Callable[[Request], Awaitable[Any]], until: Awaitable[T]
    ) -> T:
        """Answers every request with `handle`'s answer, in arrival order, until `until`
        finishes, and returns its result. Raises if answering fails first."""

        async def answer_all() -> None:
            while True:
                request = await self.next()
                reply = await self.answer(request, await handle(request))
                assert reply["type"] == "accepted", reply

        answering = asyncio.create_task(answer_all())
        waiting = asyncio.ensure_future(until)
        await asyncio.wait({answering, waiting}, return_when=asyncio.FIRST_COMPLETED)
        if not waiting.done():
            waiting.cancel()
            answering.result()
        answering.cancel()
        return waiting.result()

    async def _read(self, socket: ClientConnection) -> None:
        async for text in socket:
            message = json.loads(text)
            if message["type"] == "request":
                fields = ("workspace_id", "thread_id", "request_id", "target", "data")
                self._requests.put_nowait(Request(**{f: message[f] for f in fields}))
            elif message["type"] in ("accepted", "rejected"):
                key = (message["thread_id"], message["request_id"])
                self._replies.pop(key).set_result(message)
