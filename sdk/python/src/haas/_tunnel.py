"""The tunnel between this machine and a workspace's guest: the connections the guest opens to
the workspace's routes, answered here, and connections from here into the guest. Start at
`Tunnel`.
"""

import asyncio
import contextlib
import ipaddress
import logging
from collections.abc import Awaitable, Callable, Mapping
from typing import TYPE_CHECKING, Self

from pydantic import TypeAdapter
from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import ConnectionClosed, InvalidStatus, WebSocketException

from ._api import TunnelMessage
from ._models import HaasError, NotFound
from ._retry import Retryable, retry

if TYPE_CHECKING:
    from ._client import Workspace

logger = logging.getLogger("haas")

# The server's close code when a newer tunnel took the workspace's.
SUPERSEDED = 4000

# The close code of a stream reset by either end.
RESET = 4001

# The most bytes one read from a local connection carries.
CHUNK_SIZE = 64 * 1024

TUNNEL_MESSAGE: TypeAdapter[TunnelMessage] = TypeAdapter(TunnelMessage)

Address = tuple[ipaddress.IPv4Address | ipaddress.IPv6Address, int]


class Stream:
    """One connection carried through a workspace's tunnel. For a connection the guest opened,
    `source` is the guest's end and `destination` the route it dialed, each as `ip:port`; for
    one opened into the guest, both are None.

    Each direction ends on its own: `read` returns `b""` once the other end has finished
    sending, and `finish` ends this end's sending. Closing before both directions have ended
    resets the connection, and a reset from the other end raises ConnectionResetError.
    """

    def __init__(
        self,
        socket: ClientConnection,
        *,
        source: str | None = None,
        destination: str | None = None,
    ) -> None:
        self._socket = socket
        self.source = source
        self.destination = destination
        self._read_ended = False
        self._write_ended = False

    async def read(self) -> bytes:
        """The next bytes the other end sent, or `b""` once it has finished sending."""
        if self._read_ended:
            return b""
        try:
            message = await self._socket.recv()
        except ConnectionClosed as closed:
            raise ConnectionResetError("The tunnel stream was reset") from closed
        if isinstance(message, str):
            raise ConnectionResetError(f"Unexpected text on a tunnel stream: {message}")
        if not message:
            self._read_ended = True
        return message

    async def write(self, data: bytes) -> None:
        """Send `data` to the other end."""
        if not data:
            return
        try:
            await self._socket.send(data)
        except ConnectionClosed as closed:
            raise ConnectionResetError("The tunnel stream was reset") from closed

    async def finish(self) -> None:
        """End this end's sending; the other end reads `b""`."""
        if self._write_ended:
            return
        self._write_ended = True
        try:
            await self._socket.send(b"")
        except ConnectionClosed as closed:
            raise ConnectionResetError("The tunnel stream was reset") from closed

    async def close(self) -> None:
        """Close the stream: cleanly once both directions have ended, as the server closes it
        then, and otherwise with a reset."""
        if self._read_ended and self._write_ended:
            # The server closes a stream whose directions have both ended.
            with contextlib.suppress(ConnectionClosed):
                await self._socket.recv()
        await self._socket.close(code=RESET, reason="The stream was reset")

    async def splice(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        """Carry bytes between this stream and a local connection until both directions end,
        then close both. A reset on either side resets the other."""

        async def to_local() -> None:
            while data := await self.read():
                writer.write(data)
                await writer.drain()
            if writer.can_write_eof():
                writer.write_eof()

        async def from_local() -> None:
            while data := await reader.read(CHUNK_SIZE):
                await self.write(data)
            await self.finish()

        tasks = [asyncio.create_task(to_local()), asyncio.create_task(from_local())]
        try:
            await asyncio.gather(*tasks)
        except (ConnectionError, OSError):
            # Closing the stream unfinished resets it, and aborting the local transport resets
            # the local connection.
            writer.transport.abort()
        finally:
            for task in tasks:
                task.cancel()
            await self.close()
            writer.close()


# What answers a route: `host:port` to dial from this machine, or a handler given each stream.
# A handler that returns without finishing both directions resets the guest's connection.
Target = str | Callable[[Stream], Awaitable[None]]


class Tunnel:
    """Holds a workspace's tunnel: answers the connections its guest opens to the routes it was
    created with, and opens connections into the guest.

    `routes` maps each route, as `ip:port`, to what answers it: `host:port` to dial from this
    machine, or an async handler given each `Stream`. A connection to a route not in `routes`
    is reset, as is every routed connection while no tunnel is held. `forwards` maps ports on
    this machine's loopback address to ports on the guest: each connection to one is carried to
    the other.

    `async with` holds the tunnel until the block ends, and `hold` until it's cancelled. Either
    reconnects whenever the connection drops, until a newer tunnel takes the workspace's.
    `connect` works with or without them.

    The guest's connections to `10.0.0.5:8000` come out on this machine's port 8000, and
    `localhost:8080` here reaches the guest's port 3000:

    ```python
    workspace = await client.create_workspace(
        network=haas.NetworkConfig(routes=["10.0.0.5:8000"])
    )
    async with (
        workspace.tunnel(
            routes={"10.0.0.5:8000": "127.0.0.1:8000"}, forwards={8080: 3000}
        ) as tunnel,
        client.responder([workspace], model=MODEL),
    ):
        thread = await workspace.create_thread(model=MODEL.name)
        await thread.run(
            "Report what `curl -s http://10.0.0.5:8000/` returns. Then run "
            "`python3 -m http.server 3000 &`."
        )
        stream = await tunnel.connect(3000)
        await stream.write(b"GET / HTTP/1.0\\r\\n\\r\\n")
        await stream.finish()
        while data := await stream.read():
            print(data.decode(), end="")
        await stream.close()
    ```
    """

    def __init__(
        self,
        workspace: "Workspace",
        *,
        routes: Mapping[str, Target],
        forwards: Mapping[int, int],
    ) -> None:
        client = workspace._client
        self._url = client.base_url.replace("http", "ws", 1) + (
            f"/workspaces/{workspace.id}/tunnel"
        )
        self._give_up_after = client._give_up_after
        self._routes = {_address(route): target for route, target in routes.items()}
        self._forwards = dict(forwards)
        self._task: asyncio.Task[None] | None = None
        self._servers: list[asyncio.Server] = []
        self._streams: set[asyncio.Task[None]] = set()

    async def __aenter__(self) -> Self:
        for local, guest in self._forwards.items():
            self._servers.append(
                await asyncio.start_server(
                    lambda reader, writer, guest=guest: self._forward(
                        guest, reader, writer
                    ),
                    "127.0.0.1",
                    local,
                )
            )
        if self._routes:
            self._task = asyncio.create_task(self._run())
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        for server in self._servers:
            server.close()
        tasks = [*self._streams, *([self._task] if self._task is not None else [])]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        for server in self._servers:
            await server.wait_closed()

    async def hold(self) -> None:
        """Hold the tunnel, answering routed connections and carrying forwarded ones, until it's
        cancelled or a newer tunnel takes the workspace's.

        Errors:
        - NotFound: the workspace doesn't exist.
        - ApiUnavailable: the API stayed unreachable for longer than the client's
          give_up_after.
        - OSError: a port in `forwards` can't be listened on.
        """
        async with self:
            if self._task is None:
                # Forwards alone: they're served until this is cancelled.
                await asyncio.Future()
            else:
                await self._task

    async def _run(self) -> None:
        """Holds the tunnel and answers routed connections, reconnecting whenever the
        connection drops, until a newer tunnel takes the workspace's.

        Errors:
        - NotFound: the workspace doesn't exist.
        - ApiUnavailable: the API stayed unreachable for longer than the client's
          give_up_after.
        """
        while True:
            socket = await retry(self._give_up_after, lambda: _open(self._url))
            try:
                async for text in socket:
                    message = TUNNEL_MESSAGE.validate_json(text)
                    task = asyncio.create_task(self._answer(message))
                    self._streams.add(task)
                    task.add_done_callback(self._streams.discard)
            except ConnectionClosed as closed:
                logger.warning(
                    "The tunnel's connection closed, reconnecting: %s", closed
                )
            finally:
                await socket.close()
            if socket.close_code == SUPERSEDED:
                logger.info("A newer tunnel took the workspace's; stopping")
                return

    async def connect(self, port: int) -> Stream:
        """A new connection to `port` on the guest. It's reset if the guest's VM isn't running
        or nothing listens on the port.

        Errors:
        - NotFound: the workspace doesn't exist.
        - HaasError: no workspace service runs the workspace.
        - ApiUnavailable: the API stayed unreachable for longer than the client's
          give_up_after.
        """
        url = f"{self._url}/ports/{port}"
        return Stream(await retry(self._give_up_after, lambda: _open(url)))

    async def _answer(self, message: TunnelMessage) -> None:
        """Opens the announced stream and hands it to its route's target, or resets it when no
        target answers the route."""
        url = f"{self._url}/streams/{message.stream}"
        try:
            socket = await _open(url)
        except (HaasError, Retryable) as error:
            logger.warning("Open the stream to %s: %s", message.destination, error)
            return
        stream = Stream(socket, source=message.source, destination=message.destination)
        target = self._routes.get(_address(message.destination))
        try:
            if target is None:
                # Closing the stream unused resets the guest's connection at once.
                logger.warning("No target answers the route %s", message.destination)
            elif isinstance(target, str):
                host, _, port = target.rpartition(":")
                reader, writer = await asyncio.open_connection(
                    host.strip("[]"), int(port)
                )
                await stream.splice(reader, writer)
            else:
                await target(stream)
        except OSError as error:
            logger.warning("Answer the route %s: %s", message.destination, error)
        finally:
            await stream.close()

    async def _forward(
        self, guest: int, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        """Carries one local connection to `guest`'s port."""
        task = asyncio.current_task()
        assert task is not None
        self._streams.add(task)
        task.add_done_callback(self._streams.discard)
        try:
            stream = await self.connect(guest)
        except HaasError as error:
            logger.warning("Forward to the guest's port %s: %s", guest, error)
            writer.transport.abort()
            return
        await stream.splice(reader, writer)


async def _open(url: str) -> ClientConnection:
    """Opens a tunnel websocket. Raises Retryable while the API can't be reached or fails."""
    try:
        return await connect(url, max_size=None)
    except InvalidStatus as error:
        status = error.response.status_code
        if status >= 500:
            raise Retryable(f"Connect to {url}: {status}") from error
        body = error.response.body.decode(errors="replace")
        raise (NotFound if status == 404 else HaasError)(
            f"Connect to {url}: {status} {body}"
        ) from error
    except (OSError, TimeoutError, WebSocketException) as error:
        raise Retryable(f"Connect to {url}: {error!r}") from error


def _address(text: str) -> Address:
    """An `ip:port` route, as routes compare."""
    host, _, port = text.rpartition(":")
    return ipaddress.ip_address(host.strip("[]")), int(port)
