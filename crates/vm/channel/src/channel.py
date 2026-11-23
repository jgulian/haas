"""The guest's side of a domain's channels: the one program in the guest that holds the links to
the host, and runs each channel's program.

`crates/vm/channel/src/lib.rs` names the layers a channel is made of. This program has the guest's
end of each, for every channel: a `Splitter` and a `Joiner`, and a `Link`. The host
starts it after each boot with the channels' names:

    python3 -B channel.py guest_tools network

It returns once every channel's program is loaded, and carries on in the background. The program
of channel `name` is the module `name.py` beside this file, and its `run(channel)` gets a thread
of its own:

    def run(channel):
        channel.send({"id": 1})        # waits only on the link's window
        message = channel.receive()    # waits for the host's next message

`send` is thread-safe, and `receive` is called from one thread.

It needs `splitter.py` and `link.py`, which are put beside it.
"""

import importlib
import os
import sys
import threading

from link import Link, log
from splitter import Joiner, Splitter


def main(names):
    loaded, loading = os.pipe()
    if os.fork():
        os.close(loading)
        os._exit(0 if os.read(loaded, 1) else 1)
    os.close(loaded)
    os.setsid()

    links = []
    for name in names:
        link = Link(name)
        channel = Channel(Splitter(link), Joiner(link))
        program = importlib.import_module(name)
        threading.Thread(target=program.run, args=(channel,), daemon=True).start()
        links.append(link)
        log(f"started {name}")
    os.write(loading, b"\n")
    os.close(loading)

    # These threads aren't daemons, so they keep the program running after this returns.
    for link in links:
        threading.Thread(target=link.hold).start()


class Channel:
    """One channel's guest end, which its program sends and receives on."""

    def __init__(self, to_link, from_link):
        self._to_link = to_link
        self._from_link = from_link

    def send(self, message):
        """Sends `message`, anything msgpack carries."""
        self._to_link.put(message)

    def receive(self):
        """The host's next message, waiting for it."""
        return self._from_link.get()


if __name__ == "__main__":
    main(sys.argv[1:])
