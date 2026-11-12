"""The guest's side of a domain's channels: the one program in the guest that holds the link to
the host, and runs each channel's program.

`src/domain/channel/mod.rs` names the layers a channel is made of. This program has the guest's
end of each: a `Bridge` per channel, and for all of them a `Mux` and a `Demux`, a `Splitter` and a
`Joiner`, and the `Link`. The host starts it after each boot with the channels' names:

    python3 -B channel.py guest_tools network

It returns once every channel's program is loaded, and carries on in the background. The program
of channel `name` is the module `name.py` beside this file, and its `run(channel)` gets a thread
of its own:

    def run(channel):
        channel.send({"id": 1})        # waits only on the link's window
        message = channel.receive()    # waits for the host's next message

`send` is thread-safe, and `receive` is called from one thread.

It needs `bridge.py`, `mux.py`, `splitter.py` and `link.py`, which are put beside it.
"""

import importlib
import os
import sys
import threading

from bridge import CHECKPOINT, Bridge
from link import Link, log
from mux import Demux, Mux
from splitter import Joiner, Splitter


def main(names):
    loaded, loading = os.pipe()
    if os.fork():
        os.close(loading)
        os._exit(0 if os.read(loaded, 1) else 1)
    os.close(loaded)
    os.setsid()

    link = Link()
    mux = Mux(Splitter(link))
    demux = Demux(Joiner(link))
    for name in names:
        channel = Channel(Bridge(mux.lane(name), demux.lane(name)))
        program = importlib.import_module(name)
        threading.Thread(target=program.run, args=(channel,), daemon=True).start()
        log(f"started {name}")
    threading.Thread(target=link.hold, daemon=True).start()
    os.write(loading, b"\n")
    os.close(loading)

    demux.run()


class Channel:
    """One channel's guest end, which its program sends and receives on."""

    def __init__(self, bridge):
        self._bridge = bridge

    def send(self, message):
        """Sends `message`, anything msgpack carries."""
        self._bridge.send(message)

    def receive(self):
        """The host's next message, waiting for it.

        When the host checkpoints, this end checkpoints with it before waiting on. It saves
        nothing of its own, since a checkpoint of the VM keeps this program's memory."""
        while True:
            message = self._bridge.receive()
            if message is not CHECKPOINT:
                return message
            self._bridge.checkpoint()


if __name__ == "__main__":
    main(sys.argv[1:])
