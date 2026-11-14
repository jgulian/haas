# This file will be removed. The build will change to put the Rust `Link` from `mod.rs`, beside
# this file, into the VMs, so both ends run the same code. We aren't changing packaging right now.
"""The guest's end of a channel's link to the host, for `channel.py`, which imports it from beside
it.

`crates/primitives/link/src/link/mod.rs` says what the link does and what crosses its stream. The stream is a
vsock connection, which the guest opens to the host (CID 2) on port = its own CID, and starts with
its channel's name, as `route` in `crates/vm/channel/src/channels.rs` reads it.

    link = Link("guest_tools")
    threading.Thread(target=link.hold, daemon=True).start()
    link.put(packet)        # returns once numbered; waits only on the window
    packet = link.get()     # waits for the host's next packet

`put` is thread-safe, and `get` is called from one thread. `hold` keeps a stream open, and opens
another when a read fails, sending again whatever the host hasn't acked. A packet counts as
received once `get` returns it.

It needs `msgpack`, which the image's build installs. Python 3.9 or newer.
"""

import fcntl
import os
import socket
import struct
import sys
import threading
from collections import deque

import msgpack

# The most bytes in a packet.
MAX_PACKET = 64 * 1024
# The most packets sent and not acked per direction.
WINDOW = 64


def log(message):
    """Writes `message` to stderr, which whoever starts the program points at the VM's log."""
    sys.stderr.write(f"{os.path.basename(sys.argv[0]) or 'python'}: {message}\n")
    sys.stderr.flush()


def local_cid():
    """This guest's CID, which a restore may change."""
    with open("/dev/vsock", "rb") as vsock:
        raw = fcntl.ioctl(vsock, socket.IOCTL_VM_SOCKETS_GET_LOCAL_CID, b"\0" * 4)
    return struct.unpack("I", raw)[0]


def encode(seq, ack, packet=None):
    """One frame: its length in four big-endian bytes, then its msgpack."""
    frame = {"seq": seq, "ack": ack}
    if packet is not None:
        frame["packet"] = packet
    data = msgpack.packb(frame)
    return struct.pack(">I", len(data)) + data


class Link:
    """The numbering, the packets the host hasn't acked, and the host's packets nobody took
    yet.

    Locks are taken in the order `_wire`, `_state`. `_wire` writes one frame at a time, in order;
    `_state` guards everything else and is never held while writing.
    """

    def __init__(self, channel):
        self._channel = channel
        self._wire = threading.Lock()
        self._state = threading.Condition()
        self._sock = None
        self._acked = 0
        # The packets sent after `_acked`.
        self._unacked = deque()
        # The highest seq the host's packets reached here, and the highest `get` gave.
        self._taken = 0
        self._received = 0
        self._advertised = 0
        self._inbox = deque()

    def put(self, packet):
        """Sends `packet`, at most `MAX_PACKET` bytes, once the window has room."""
        assert len(packet) <= MAX_PACKET, "A packet is cut to fit"
        while True:
            with self._state:
                while len(self._unacked) >= WINDOW:
                    self._state.wait()
            with self._wire:
                with self._state:
                    if len(self._unacked) >= WINDOW:
                        continue
                    self._unacked.append(packet)
                    frame = self._frame(self._sent(), packet)
                    sock = self._sock
                self._write(sock, frame)
                return

    def get(self):
        """The host's next packet, waiting for it. It counts as received from now on."""
        with self._state:
            while not self._inbox:
                self._state.wait()
            seq, packet = self._inbox.popleft()
            self._received = seq
            due = not self._inbox or seq - self._advertised >= WINDOW // 4
        if due:
            self._ack()
        return packet

    def hold(self):
        """Keeps a stream to the host open, forever. It has its own thread. A failed connect
        ends the program."""
        while True:
            sock = socket.socket(socket.AF_VSOCK, socket.SOCK_STREAM)
            try:
                sock.connect((socket.VMADDR_CID_HOST, local_cid()))
            except OSError as error:
                log(f"the link of {self._channel} could not connect: {error!r}")
                os._exit(1)
            try:
                self._serve(sock)
            except (OSError, ValueError) as error:
                log(f"the link of {self._channel} lost its connection: {error!r}")
            finally:
                with self._state:
                    self._sock = None
                sock.close()

    def _sent(self):
        return self._acked + len(self._unacked)

    def _frame(self, seq, packet=None):
        """The frame `seq` as it's written, carrying `packet` or acking only. Holds `_state`."""
        self._advertised = self._received
        return encode(seq, self._received, packet)

    def _write(self, sock, frame):
        """Writes `frame` if there is a stream; a packet that can't go out now goes out again
        on the next. Holds `_wire`."""
        if sock is None:
            return
        try:
            sock.sendall(frame)
        except OSError:
            pass

    def _ack(self):
        with self._wire:
            with self._state:
                if self._sock is None or self._received == self._advertised:
                    return
                frame = self._frame(self._sent())
                sock = self._sock
            self._write(sock, frame)

    def _serve(self, sock):
        """Names its channel on `sock` and sends again what the host hasn't acked, then takes the
        host's frames until the stream ends. A frame cut off with it is dropped."""
        name = self._channel.encode()
        sock.sendall(struct.pack(">I", len(name)) + name)

        reader = sock.makefile("rb")
        host = self._read(reader)
        if host is None:
            return
        with self._wire:
            with self._state:
                if host["seq"] < self._taken or host["ack"] < self._acked:
                    log(f"the host has no record of the link of {self._channel}; starting over")
                    self._start_over()
                self._take_ack(host["ack"])
                frames = [self._frame(self._sent())]
                frames += [
                    self._frame(seq, packet)
                    for seq, packet in enumerate(self._unacked, self._acked + 1)
                ]
                self._sock = sock
                self._state.notify_all()
            for frame in frames:
                sock.sendall(frame)
        log(f"the link of {self._channel} connected as CID {local_cid()}")

        while (frame := self._read(reader)) is not None:
            self._take(frame)

    def _start_over(self):
        """Forgets every position: the host has no record of this link, as after a restore by a
        new service or lease.
        Nothing in flight is needed then, since no request is outstanding across a save."""
        self._acked = self._taken = self._received = self._advertised = 0
        self._unacked.clear()
        self._inbox.clear()

    def _read(self, reader):
        """The host's next frame, or None when the stream ended before all of it."""
        header = reader.read(4)
        if len(header) < 4:
            return None
        (length,) = struct.unpack(">I", header)
        data = reader.read(length)
        if len(data) < length:
            return None
        return msgpack.unpackb(data)

    def _take_ack(self, ack):
        while self._acked < ack and self._unacked:
            self._unacked.popleft()
            self._acked += 1
        self._state.notify_all()

    def _take(self, frame):
        with self._state:
            self._take_ack(frame["ack"])
            if "packet" not in frame or frame["seq"] <= self._taken:
                return
            self._taken = frame["seq"]
            self._inbox.append((frame["seq"], frame["packet"]))
            self._state.notify_all()
