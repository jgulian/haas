"""The websocket that answers the model and client-tool requests of every thread on some
workspaces, one task per request. Start at `Responder`.
"""

import asyncio
import base64
import logging
import re
from collections import OrderedDict
from collections.abc import Iterable
from typing import TYPE_CHECKING, Any, Self

from pydantic import TypeAdapter
from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import ConnectionClosed, WebSocketException

from ._api import Answer, Error, Rejected, Request, ServerMessage, Subscribe, Subscribed
from ._models import InvalidRequest, Model, ModelCall, ToolContext
from ._retry import Retryable, retry

if TYPE_CHECKING:
    from ._client import Haas
    from ._tools import Tool

logger = logging.getLogger("haas")

# The server's close code when a newer responder took one of the workspaces.
SUPERSEDED = 4000

Key = tuple[int, int]

SERVER_MESSAGE: TypeAdapter[ServerMessage] = TypeAdapter(ServerMessage)

# A reference, `haas-file:<mime>;files/<uuid>`, that stands in a model request where an image
# `data:` URL would; the server's `harness::image` module writes them.
IMAGE_REFERENCE = re.compile(r"haas-file:(image/[^;,]+);(files/[0-9a-f-]{36})")

# How many characters of image `data:` URLs a responder keeps for the requests that follow.
IMAGE_CACHE_LIMIT = 256 * 2**20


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
        model: Model | None,
        tools: Iterable["Tool"],
    ) -> None:
        self._client = client
        self._url = client.base_url.replace("http", "ws", 1) + "/responder"
        self._workspaces = workspaces
        self._model = model
        self._tools = {tool.name: tool for tool in tools}
        self._state = client._state
        self._give_up_after = client._give_up_after
        # Validated rather than constructed, so the API's target names are written only there.
        self._subscription = Subscribe.model_validate(
            {
                "type": "subscribe",
                "workspaces": workspaces,
                "targets": [
                    target
                    for target, present in (("model", model), ("client", self._tools))
                    if present
                ],
            }
        )
        self._socket: ClientConnection | None = None
        # Each request this responder started: its running handler, or its answer until the
        # server accepts or rejects it. Saved answers from an earlier run start here too.
        self._requests: dict[Key, asyncio.Task[None] | dict[str, Any]] = dict(
            self._state.answers() if self._state is not None else {}
        )
        self._task: asyncio.Task[None] | None = None
        # The `data:` URL of each image recently referenced, least recently used first, as each
        # model request repeats the images of the requests before it.
        self._images: OrderedDict[str, str] = OrderedDict()
        self._images_size = 0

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
            # Requests carry model inputs, images included, so they can exceed the websockets
            # default of 1 MiB; they come from the API this client chose to trust.
            socket = await connect(self._url, max_size=None)
        except (OSError, TimeoutError, WebSocketException) as error:
            raise Retryable(f"Connect to {self._url}: {error!r}") from error
        try:
            await socket.send(self._subscription.model_dump_json())
            reply = SERVER_MESSAGE.validate_json(await socket.recv())
        except (OSError, TimeoutError, WebSocketException) as error:
            await socket.close()
            raise Retryable(f"Subscribe at {self._url}: {error!r}") from error
        if not isinstance(reply, Subscribed):
            await socket.close()
            raise InvalidRequest(
                reply.message if isinstance(reply, Error) else str(reply)
            )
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
                await self._receive(SERVER_MESSAGE.validate_json(text))
        except ConnectionClosed as closed:
            if closed.rcvd is None or closed.rcvd.code != SUPERSEDED:
                logger.warning(
                    "The responder's connection closed, reconnecting: %s", closed
                )
        finally:
            self._socket = None
        return socket.close_code == SUPERSEDED

    async def _receive(self, message: ServerMessage) -> None:
        if isinstance(message, Subscribed | Error):
            logger.warning("Unexpected message from the server: %s", message)
            return

        key: Key = (message.thread_id, message.request_id)
        if not isinstance(message, Request):
            if isinstance(message, Rejected):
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

    async def _handle(self, key: Key, message: Request) -> None:
        answer = await self._answer(message)
        if answer is None:
            self._requests.pop(key, None)
            return
        self._requests[key] = answer
        if self._state is not None:
            self._state.set_answer(key, answer)
        await self._send_answer(key, answer)

    async def _attach_images(self, body: Any) -> Any:
        """`body` with each image reference replaced by the `data:` URL it stands for,
        downloading each image not in the responder's cache once.

        Errors:
        - HaasError: an image couldn't be downloaded.
        """
        urls: dict[str, str] = {}

        def references(value: Any) -> None:
            if isinstance(value, str) and IMAGE_REFERENCE.fullmatch(value):
                urls[value] = ""
            elif isinstance(value, list):
                for item in value:
                    references(item)
            elif isinstance(value, dict):
                for item in value.values():
                    references(item)

        def attach(value: Any) -> Any:
            if isinstance(value, str):
                return urls.get(value, value)
            if isinstance(value, list):
                return [attach(item) for item in value]
            if isinstance(value, dict):
                return {name: attach(item) for name, item in value.items()}
            return value

        references(body)
        for reference in urls:
            urls[reference] = await self._image(reference)
        return attach(body)

    async def _image(self, reference: str) -> str:
        """The `data:` URL `reference` stands for, from the cache or downloaded into it.

        Errors:
        - HaasError: the image couldn't be downloaded.
        """
        url = self._images.get(reference)
        if url is not None:
            self._images.move_to_end(reference)
            return url
        parts = IMAGE_REFERENCE.fullmatch(reference)
        assert parts is not None
        mime, key = parts.groups()
        data = await self._client._download(key, None)
        assert data is not None
        url = f"data:{mime};base64,{base64.b64encode(data).decode()}"
        # Another request may have downloaded it meanwhile.
        if reference not in self._images:
            self._images[reference] = url
            self._images_size += len(url)
        while self._images_size > IMAGE_CACHE_LIMIT:
            _, evicted = self._images.popitem(last=False)
            self._images_size -= len(evicted)
        return url

    async def _answer(self, message: Request) -> dict[str, Any] | None:
        """Runs the request's model handler or tool. Returns None when there is none for it."""
        data = message.data
        ids = (message.workspace_id, message.thread_id, message.request_id)
        if message.target == "model":
            if self._model is None:
                return None
            try:
                body = await self._attach_images(data["body"])
                events = await self._model.respond(ModelCall(*ids, body=body))
            except Exception as error:
                logger.exception("Model %r failed", self._model.name)
                events = [{"type": "error", "message": str(error)}]
            return {"type": "model", "events": events}

        tool = self._tools.get(data["name"])
        if tool is None:
            logger.warning("No tool %r; leaving its call unanswered", data["name"])
            return None
        ctx = ToolContext(
            workspace=self._client.workspace(
                message.workspace_id, thread_id=message.thread_id
            ),
            thread_id=message.thread_id,
            request_id=message.request_id,
        )
        try:
            output = await tool.call(data["arguments"], ctx)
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
        message = Answer(
            type="answer", thread_id=thread_id, request_id=request_id, data=answer
        )
        try:
            await socket.send(message.model_dump_json())
        except ConnectionClosed:
            pass
