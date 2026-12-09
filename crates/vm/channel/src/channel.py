"""The guest's side of a machine's channels: a background daemon holding the single link to the
host, and a `Channel` library that guest scripts import to talk to it.

The host starts the daemon once after boot:

    python3 -B channel.py

It returns once the Unix socket at `SOCKET_PATH` is listening, and carries on in the background.
Guest scripts then import `Channel` and open their own channel by name:

    from channel import Channel

    channel = Channel("guest_tools")
    channel.send({"id": 1})
    message = channel.receive()

`send` is thread-safe, and `receive` is called from one thread. Messages arriving from the host for
a channel that no script has opened yet are dropped.

The daemon keeps the `CLOCK_CHANNEL` channel for itself: each host message on it is the nanoseconds
since the epoch, and the daemon sets the guest's clock to it before handing on the next message.

It needs `splitter.py`, `link.py`, and `msgpack`, which live beside it / in the image.
"""

import os
import socket
import struct
import threading
import time

import msgpack
from link import Link, log
from splitter import Joiner, Splitter

SOCKET_PATH = "/tmp/haas-channel.sock"
CLOCK_CHANNEL = "clock"


def _write_frame(sock, payload):
    sock.sendall(struct.pack(">I", len(payload)) + payload)


def _read_exact(sock, length):
    chunks = []
    remaining = length
    while remaining > 0:
        chunk = sock.recv(remaining)
        if not chunk:
            return None
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def _read_frame(sock):
    header = _read_exact(sock, 4)
    if header is None:
        return None
    (length,) = struct.unpack(">I", header)
    return _read_exact(sock, length)


class Channel:
    """One channel's guest end, connected to the channel daemon over `SOCKET_PATH`."""

    def __init__(self, name):
        self._name = name
        self._send_lock = threading.Lock()
        self._sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self._sock.connect(SOCKET_PATH)
        _write_frame(self._sock, name.encode("utf-8"))
        if _read_exact(self._sock, 1) is None:
            self._sock.close()
            raise EOFError(f"channel daemon closed while registering {name!r}")

    def send(self, message):
        """Sends `message`, anything msgpack carries. Thread-safe."""
        payload = msgpack.packb(message)
        with self._send_lock:
            _write_frame(self._sock, payload)

    def receive(self):
        """The host's next message on this channel, waiting for it."""
        payload = _read_frame(self._sock)
        if payload is None:
            raise EOFError(f"channel {self._name!r} closed")
        return msgpack.unpackb(payload)

    def close(self):
        self._sock.close()


def _serve_client(conn, splitter, clients, clients_lock):
    name = None
    try:
        raw_name = _read_frame(conn)
        if raw_name is None:
            return
        name = raw_name.decode("utf-8")
        write_lock = threading.Lock()
        with write_lock:
            with clients_lock:
                clients[name] = (conn, write_lock)
            conn.sendall(b"\n")
        log(f"opened channel {name}")

        while (payload := _read_frame(conn)) is not None:
            message = msgpack.unpackb(payload)
            splitter.put([name, message])
    except (OSError, ValueError) as error:
        log(f"channel {name!r} client ended: {error!r}")
    finally:
        if name is not None:
            with clients_lock:
                existing = clients.get(name)
                if existing is not None and existing[0] is conn:
                    del clients[name]
        conn.close()


def _accept_clients(server, splitter, clients, clients_lock):
    while True:
        conn, _ = server.accept()
        threading.Thread(
            target=_serve_client,
            args=(conn, splitter, clients, clients_lock),
            daemon=True,
        ).start()


def _dispatch_from_host(joiner, clients, clients_lock):
    while True:
        envelope = joiner.get()
        name, message = envelope
        if name == CLOCK_CHANNEL:
            time.clock_settime_ns(time.CLOCK_REALTIME, message)
            continue
        with clients_lock:
            client = clients.get(name)
        if client is None:
            continue
        conn, write_lock = client
        payload = msgpack.packb(message)
        with write_lock:
            try:
                _write_frame(conn, payload)
            except OSError:
                pass


def main():
    loaded, loading = os.pipe()
    if os.fork():
        os.close(loading)
        os._exit(0 if os.read(loaded, 1) else 1)
    os.close(loaded)
    os.setsid()

    try:
        os.unlink(SOCKET_PATH)
    except FileNotFoundError:
        pass
    server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    server.bind(SOCKET_PATH)
    server.listen()

    link = Link()
    splitter = Splitter(link)
    joiner = Joiner(link)
    clients = {}
    clients_lock = threading.Lock()

    threading.Thread(
        target=_accept_clients,
        args=(server, splitter, clients, clients_lock),
        daemon=True,
    ).start()
    threading.Thread(
        target=_dispatch_from_host,
        args=(joiner, clients, clients_lock),
        daemon=True,
    ).start()

    os.write(loading, b"\n")
    os.close(loading)

    link.hold()


if __name__ == "__main__":
    main()
