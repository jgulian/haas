"""The guest's end of haas's guest channels, for programs in the guest. Images install it as
`/usr/local/lib/haas/channel.py`, beside the programs that import it.

`src/workspace/channel/mod.rs` is the reference for the protocol: newline-delimited JSON over
one vsock stream per channel, which the guest program opens to the host (CID 2) on port = its own
CID.

    channel = Channel.connect("exec")
    channel.send({"id": 1, "stdout": "..."})   # returns once numbered; waits only on the window
    message = channel.receive()                # waits for the host's next message

Messages travel asynchronously; the calls are synchronous and thread-safe. The channel holds
its connection in a background thread and opens it again as soon as a read fails, as a
restore's transport reset makes it, sending again whatever the host hasn't acked. A VM restored
by a new service or lease has a host with no record of the channel, so the channel then starts
its numbering over and drops what the old host hadn't acked. A program that restarts starts its channel
over too, which the host takes for a fault. A message counts as received once `receive`
returns it.

Standard library only, Python 3.9 or newer.
"""

import fcntl
import json
import os
import socket
import struct
import sys
import threading
from collections import deque

# The longest line either end sends, newline included.
MAX_LINE = 1024 * 1024
# The most messages, and bytes of lines, sent and not acked per direction.
WINDOW_MESSAGES = 64
WINDOW_BYTES = 4 * 1024 * 1024
# The serial port QEMU writes to the VM's serial log; /dev/console is the screen, since the
# images' kernels name tty0 last.
SERIAL = "/dev/ttyS0"


def log(message):
    """Writes `message` to the serial log, or to stderr for a program that can't open it."""
    line = f"{os.path.basename(sys.argv[0]) or 'python'}: {message}\n"
    try:
        with open(SERIAL, "w") as serial:
            serial.write(line)
    except OSError:
        sys.stderr.write(line)


def local_cid():
    """This guest's CID, which a restore may change."""
    with open("/dev/vsock", "rb") as vsock:
        raw = fcntl.ioctl(vsock, socket.IOCTL_VM_SOCKETS_GET_LOCAL_CID, b"\0" * 4)
    return struct.unpack("I", raw)[0]


def encode(line):
    return (json.dumps(line, separators=(",", ":")) + "\n").encode()


class Channel:
    """One channel's guest end: its numbering, the messages the host hasn't acked, and the
    host's messages not yet received.

    Locks are taken in the order `_wire`, `_state`. `_wire` writes one line at a time, in
    order; `_state` guards everything else and is never held while writing.
    """

    @classmethod
    def connect(cls, name):
        """The channel `name`, connecting in the background. A failed connect ends the
        program, for its supervisor to start again."""
        channel = cls(name)
        threading.Thread(target=channel._hold, daemon=True).start()
        return channel

    def __init__(self, name):
        self.name = name
        self._wire = threading.Lock()
        self._state = threading.Condition()
        self._sock = None
        self._acked = 0
        # The messages after `_acked`, as their encoded bodies, and their line sizes.
        self._unacked = deque()
        self._unacked_bytes = 0
        # The highest seq the host's messages reached here, and the highest received.
        self._taken = 0
        self._received = 0
        self._advertised = 0
        self._inbox = deque()

    def send(self, body):
        """Sends `body`, any JSON value but None, once the window has room."""
        text = json.dumps(body, separators=(",", ":"))
        size = len(text) + 64
        if body is None or size > MAX_LINE:
            raise ValueError("a message is a JSON value but null, and fits in a line")
        while True:
            with self._state:
                while not self._has_room(size):
                    self._state.wait()
            with self._wire:
                with self._state:
                    if not self._has_room(size):
                        continue
                    self._unacked.append((text, size))
                    self._unacked_bytes += size
                    line = self._line(self._sent(), text)
                    sock = self._sock
                self._write(sock, line)
                return

    def receive(self):
        """The host's next message, waiting for it. It counts as received from now on."""
        with self._state:
            while not self._inbox:
                self._state.wait()
            seq, body = self._inbox.popleft()
            self._received = seq
            due = not self._inbox or seq - self._advertised >= WINDOW_MESSAGES // 4
        if due:
            self._ack()
        return body

    def _sent(self):
        return self._acked + len(self._unacked)

    def _has_room(self, size):
        return (
            len(self._unacked) < WINDOW_MESSAGES
            and self._unacked_bytes + size <= WINDOW_BYTES
        )

    def _line(self, seq, text=None):
        """A line for `seq`, carrying `text` as its body or acking only. Holds `_state`."""
        self._advertised = self._received
        body = "" if text is None else f',"body":{text}'
        return f'{{"seq":{seq},"ack":{self._received}{body}}}\n'.encode()

    def _write(self, sock, line):
        """Writes `line` if there is a connection; a message that can't go out now goes out
        again on the next. Holds `_wire`."""
        if sock is None:
            return
        try:
            sock.sendall(line)
        except OSError:
            pass

    def _ack(self):
        with self._wire:
            with self._state:
                if self._sock is None or self._received == self._advertised:
                    return
                line = self._line(self._sent())
                sock = self._sock
            self._write(sock, line)

    def _hold(self):
        while True:
            sock = socket.socket(socket.AF_VSOCK, socket.SOCK_STREAM)
            try:
                sock.connect((socket.VMADDR_CID_HOST, local_cid()))
            except OSError as error:
                log(f"channel {self.name} could not connect: {error!r}")
                os._exit(1)
            try:
                self._serve(sock)
            except (OSError, ValueError) as error:
                log(f"channel {self.name} lost its connection: {error!r}")
            finally:
                with self._state:
                    self._sock = None
                sock.close()

    def _serve(self, sock):
        """Opens the channel on `sock`, sends again what the host hasn't acked, then takes the
        host's lines until the connection ends. A line cut off with it is dropped."""
        reader = sock.makefile("rb")
        sock.sendall(encode({"channel": self.name}))
        host = self._read(reader)
        if host is None:
            return
        with self._wire:
            with self._state:
                if host["seq"] < self._taken or host["ack"] < self._acked:
                    log(
                        f"channel {self.name}: the host has no record of it; starting over"
                    )
                    self._start_over()
                self._take_ack(host["ack"])
                lines = [self._line(self._sent())]
                lines += [
                    self._line(seq, text)
                    for seq, (text, _) in enumerate(self._unacked, self._acked + 1)
                ]
                self._sock = sock
                self._state.notify_all()
            for line in lines:
                sock.sendall(line)
        log(f"channel {self.name} connected as CID {local_cid()}")

        while (line := self._read(reader)) is not None:
            self._take(line)

    def _start_over(self):
        """Forgets every position: the host has no record of this channel, as after a restore
        by a new service or lease.
        Nothing in flight is needed then, since no request is outstanding across a save."""
        self._acked = self._taken = self._received = self._advertised = 0
        self._unacked.clear()
        self._unacked_bytes = 0
        self._inbox.clear()

    def _read(self, reader):
        line = reader.readline(MAX_LINE + 1)
        if not line.endswith(b"\n"):
            return None
        return json.loads(line)

    def _take_ack(self, ack):
        while self._acked < ack and self._unacked:
            self._unacked_bytes -= self._unacked.popleft()[1]
            self._acked += 1
        self._state.notify_all()

    def _take(self, line):
        with self._state:
            self._take_ack(line["ack"])
            if "body" not in line or line["seq"] <= self._taken:
                return
            self._taken = line["seq"]
            self._inbox.append((line["seq"], line["body"]))
            self._state.notify_all()
