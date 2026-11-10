# This file will be removed. The build will change to put the Rust `Mux` and `Demux` from `mod.rs`,
# beside this file, into the VMs, so both ends run the same code. We aren't changing packaging
# right now.
"""A guest program's ends of a channel that carries many lanes of messages, for programs in the
guest, which import it from beside them. The other ends are a Rust `Demux` and `Mux`.

A message crosses the channel the same way as `Muxed` in `src/util/mux/mod.rs`:
`{"lane": name, "message": message}`. A channel is an object with `put(muxed)` or with `get()`,
which waits for the next one, like a `queue.Queue`.

    mux = Mux(to_channel)
    to_echo = mux.lane("echo")
    to_echo.put({"id": 1})

    demux = Demux(from_channel)
    from_echo = demux.lane("echo")
    threading.Thread(target=demux.run, daemon=True).start()
    message = from_echo.get()

Standard library only.
"""

import queue


class Mux:
    """The end of the channel that the lanes' messages go into."""

    def __init__(self, to_channel):
        self._to_channel = to_channel

    def lane(self, name):
        """Gives what lane `name` puts its messages on. The `Demux` has a lane of the same name."""
        return _MuxLane(name, self._to_channel)


class _MuxLane:
    def __init__(self, name, to_channel):
        self._name = name
        self._to_channel = to_channel

    def put(self, message):
        """Puts `message` on the channel with this lane's name."""
        self._to_channel.put({"lane": self._name, "message": message})


class Demux:
    """The end of the channel that the lanes' messages come out of."""

    def __init__(self, from_channel):
        self._from_channel = from_channel
        self._lanes = {}

    def lane(self, name):
        """Gives the `queue.Queue` that lane `name` gets its messages from. It's called before
        `run`."""
        assert name not in self._lanes, "A lane is added once"
        self._lanes[name] = queue.Queue()

        return self._lanes[name]

    def run(self):
        """Moves each message from the channel to its lane, forever. It has its own thread."""
        while True:
            muxed = self._from_channel.get()
            self._lanes[muxed["lane"]].put(muxed["message"])
