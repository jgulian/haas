# This file will be removed. The build will change to put the Rust `split` and `join` from
# `mod.rs`, beside this file, into the VMs, so both ends run the same code. We aren't changing
# packaging right now.
"""Messages of any size over the link, which carries only packets, for `channel.py`, which imports
it from beside it.

`crates/primitives/link/src/splitter/mod.rs` says how a message crosses as packets. A link is an object with
`put(packet)` and `get()`, like `Link` in `link.py`.

    splitter = Splitter(link)
    splitter.put({"id": 1})

    joiner = Joiner(link)
    message = joiner.get()

`put` is thread-safe, and `get` is called from one thread. It needs `msgpack`, which the image's
build installs.
"""

import struct
import threading

import msgpack
from link import MAX_PACKET

# The most bytes of msgpack in one message.
MAX_MESSAGE = 16 * 1024 * 1024


class Splitter:
    """The end of the link that messages go into."""

    def __init__(self, to_link):
        self._to_link = to_link
        # Held while a message's packets go to the link, so they stay together.
        self._sending = threading.Lock()

    def put(self, message):
        """Sends `message`, anything msgpack carries, as packets."""
        data = msgpack.packb(message)
        if len(data) > MAX_MESSAGE:
            raise ValueError(f"a message is at most {MAX_MESSAGE} bytes")
        data = struct.pack(">I", len(data)) + data
        with self._sending:
            for start in range(0, len(data), MAX_PACKET):
                self._to_link.put(data[start : start + MAX_PACKET])


class Joiner:
    """The end of the link that messages come out of."""

    def __init__(self, from_link):
        self._from_link = from_link

    def get(self):
        """The host's next message, waiting for all of its packets."""
        first = self._from_link.get()
        (length,) = struct.unpack(">I", first[:4])
        data = bytearray(first[4:])
        while len(data) < length:
            data += self._from_link.get()
        return msgpack.unpackb(bytes(data))
