import asyncio
import json
import logging
from collections.abc import Awaitable, Callable, Iterable
from typing import TYPE_CHECKING, Any, Self

from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import ConnectionClosed, WebSocketException

from .models import InvalidRequest, ModelCall
from .retry import Retryable, retry
from .tools import Tool, ToolContext

if TYPE_CHECKING:
    from .client import Haas

logger = logging.getLogger("haas")

# The server's close code when a newer responder took one of the workspaces.
SUPERSEDED = 4000

Key = tuple[int, int]


class Responder:
    """Answers the model and client-tool requests of every thread on some workspaces.

    Each request's handler runs as its own task, so a slow handler never blocks the
    connection or other handlers. `await run()` answers until cancelled, or until a newer
    responder takes a workspace; `async with` runs it in a task and cancels it on exit.

    When the connection drops, handlers keep running and it reconnects, taking the workspaces
    back and sending every finished answer. The server then sends every open request again: a
    finished answer is sent, a running handler is left alone, and the rest start.
    """

    def __init__(
        self,
        client: "Haas",
        workspaces: list[int],
        *,
        model: Callable[[ModelCall], Awaitable[list[dict[str, Any]]]] | None,
        tools: Iterable[Tool],
    ) -> None:
        self._client = client
        self._url = client.base_url.replace("http", "ws", 1) + "/responder"
        self._workspaces = workspaces
        self._model = model
        self._tools = {tool.name: tool for tool in tools}
        self._state = client._state
        self._give_up_after = client._give_up_after
        self._targets = [
            target
            for target, present in (("model", model), ("client", self._tools))
            if present
        ]
        self._socket: ClientConnection | None = None
        # Each request this responder started: its running handler, or its answer until the
        # server accepts or rejects it. Saved answers from an earlier run start here too.
        self._requests: dict[Key, asyncio.Task[None] | dict[str, Any]] = dict(
            self._state.answers() if self._state is not None else {}
        )
        self._task: asyncio.Task[None] | None = None

    async def __aenter__(self) -> Self:
        self._task = asyncio.create_task(self.run())
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        assert self._task is not None
        self._task.cancel()
        try:
            await self._task
        except asyncio.CancelledError:
            pass

    async def run(self) -> None:
        """Subscribe and answer requests, reconnecting whenever the connection drops."""
        try:
            while True:
                socket = await retry(self._give_up_after, self._subscribe)
                try:
                    if await self._serve(socket):
                        logger.info("A newer responder took the workspaces; stopping")
                        return
                finally:
                    await socket.close()
        finally:
            for entry in self._requests.values():
                if isinstance(entry, asyncio.Task):
                    entry.cancel()

    async def _subscribe(self) -> ClientConnection:
        """Connects and takes the workspaces. Raises Retryable when the API can't be reached."""
        try:
            socket = await connect(self._url)
        except (OSError, TimeoutError, WebSocketException) as error:
            raise Retryable(f"Connect to {self._url}: {error!r}") from error
        subscribe = {
            "type": "subscribe",
            "workspaces": self._workspaces,
            "targets": self._targets,
        }
        try:
            await socket.send(json.dumps(subscribe))
            reply = json.loads(await socket.recv())
        except (OSError, TimeoutError, WebSocketException) as error:
            await socket.close()
            raise Retryable(f"Subscribe at {self._url}: {error!r}") from error
        if reply["type"] != "subscribed":
            await socket.close()
            raise InvalidRequest(reply.get("message", str(reply)))
        return socket

    async def _serve(self, socket: ClientConnection) -> bool:
        """Answers on one connection until it closes. Returns whether a newer responder took
        over."""
        self._socket = socket
        try:
            # The server re-sends open requests, but not one whose answer it accepted before the
            # connection dropped, so finished answers go first: every reply, accepted or
            # rejected, clears one.
            for key, entry in list(self._requests.items()):
                if isinstance(entry, dict):
                    await self._send_answer(key, entry)
            async for text in socket:
                await self._receive(json.loads(text))
        except ConnectionClosed:
            pass
        finally:
            self._socket = None
        return socket.close_code == SUPERSEDED

    async def _receive(self, message: dict[str, Any]) -> None:
        if message["type"] not in ("request", "accepted", "rejected", "withdrawn"):
            logger.warning("Unexpected message from the server: %s", message)
            return

        key: Key = (message["thread_id"], message["request_id"])
        if message["type"] != "request":
            if message["type"] == "rejected":
                logger.warning("The server rejected an answer: %s", message)
            self._forget(key)
            return

        entry = self._requests.get(key)
        if entry is None:
            self._requests[key] = asyncio.create_task(self._handle(key, message))
        elif isinstance(entry, dict):
            await self._send_answer(key, entry)

    def _forget(self, key: Key) -> None:
        entry = self._requests.pop(key, None)
        if isinstance(entry, asyncio.Task):
            entry.cancel()
        if self._state is not None:
            self._state.set_answer(key, None)

    async def _handle(self, key: Key, message: dict[str, Any]) -> None:
        answer = await self._answer(message)
        if answer is None:
            self._requests.pop(key, None)
            return
        self._requests[key] = answer
        if self._state is not None:
            self._state.set_answer(key, answer)
        await self._send_answer(key, answer)

    async def _answer(self, message: dict[str, Any]) -> dict[str, Any] | None:
        """Runs the request's model handler or tool. Returns None when there is none for it."""
        data = message["data"]
        ids = (message["workspace_id"], message["thread_id"], message["request_id"])
        if message["target"] == "model":
            if self._model is None:
                return None
            try:
                events = await self._model(ModelCall(*ids, body=data["body"]))
            except Exception as error:
                logger.exception("The model handler failed")
                events = [{"type": "error", "message": str(error)}]
            return {"type": "model", "events": events}

        tool = self._tools.get(data["name"])
        if tool is None:
            logger.warning("No tool %r; leaving its call unanswered", data["name"])
            return None
        context = ToolContext(
            workspace=self._client.workspace(message["workspace_id"]),
            thread=self._client.thread(message["thread_id"]),
            request_id=message["request_id"],
        )
        try:
            output = await tool.call(data["arguments"], context)
        except Exception as error:
            logger.exception("Tool %r failed", tool.name)
            return {"type": "client", "error": str(error)}
        return {"type": "client", "output": output}

    async def _send_answer(self, key: Key, answer: dict[str, Any]) -> None:
        """Sends an answer if connected; otherwise it goes when the request arrives again."""
        socket = self._socket
        if socket is None:
            return
        thread_id, request_id = key
        message = {
            "type": "answer",
            "thread_id": thread_id,
            "request_id": request_id,
            "data": answer,
        }
        try:
            await socket.send(json.dumps(message))
        except ConnectionClosed:
            pass
