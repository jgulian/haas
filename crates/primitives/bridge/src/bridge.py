# This file will be removed. The build will change to put the Rust `Bridge` from `mod.rs`, beside
# this file, into the VMs, so both ends run the same code. We aren't changing packaging right now.
"""A guest program's end of a channel whose other end is a Rust `Bridge` across a transport, for
programs in the guest, which import it from beside them.

It sends the same frames as `Frame` in `crates/primitives/bridge/src/lib.rs`: `{"message": message}` for a
message, and `"checkpoint"` for the mark an end sends when it checkpoints. The transport is two
objects: `to_transport.put(frame)` and `from_transport.get()`, which waits for the next frame, like
a `queue.Queue`. It's trusted to give the other end each frame whole, once and in order.

    bridge = Bridge(to_transport, from_transport)
    bridge.send({"id": 1})
    message = bridge.receive()
    if message is CHECKPOINT:      # the other end checkpointed
        state = bridge.checkpoint()

`receive` and `checkpoint` are called from one thread. Standard library only.
"""

from collections import deque

# What `receive` gives in place of a message when the other end's mark comes.
CHECKPOINT = object()

# The frame an end sends when it checkpoints.
_MARK = "checkpoint"


class Bridge:
    def __init__(self, to_transport, from_transport):
        self._to_transport = to_transport
        self._from_transport = from_transport
        # Messages `checkpoint` took from the transport that `receive` hasn't given yet.
        self._unreceived = deque()
        # Whether the other end's mark came, after which nothing is taken from the transport until
        # this end checkpoints.
        self._other_end_marked = False

    def send(self, message):
        """Sends `message` to the other end. It may wait for the transport to have room."""
        self._to_transport.put({"message": message})

    def receive(self):
        """Gives the other end's next message, waiting for it, or `CHECKPOINT` when the other end
        checkpointed before sending one. After `CHECKPOINT`, the next call is `checkpoint`."""
        assert not self._other_end_marked, (
            "This end checkpoints right after the other end's mark"
        )

        if self._unreceived:
            return self._unreceived.popleft()

        frame = self._from_transport.get()
        if frame == _MARK:
            self._other_end_marked = True
            return CHECKPOINT

        return frame["message"]

    def checkpoint(self):
        """What this end saves at a checkpoint: the messages the other end sent before its
        checkpoint that `receive` hasn't given. It waits for the other end to checkpoint.

        Every `send` before this call is across before this end's mark, so this end has nothing
        of its own to save."""
        self._to_transport.put(_MARK)

        while not self._other_end_marked:
            frame = self._from_transport.get()
            if frame == _MARK:
                self._other_end_marked = True
            else:
                self._unreceived.append(frame["message"])
        self._other_end_marked = False

        return {"unreceived": list(self._unreceived)}
