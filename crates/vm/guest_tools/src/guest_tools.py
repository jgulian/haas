"""Guest tools: runs the host's commands, on the `guest_tools` channel, as root.

`crates/vm/guest_tools/src/lib.rs` is the reference for the messages. Started after boot as a
standalone script, importing `Channel` from `channel.py` beside it. It answers one request at a
time, each at once, while the commands run beside it.

Standard library + `channel.py`, Python 3.9 or newer.
"""

import os
import subprocess
import threading

from channel import Channel # type: ignore

# The most bytes of output one answer carries, and the most a command's kept output holds before
# its reader waits.
OUTPUT_PIECE = 512 * 1024


def main():
    loaded, loading = os.pipe()
    if os.fork():
        os.close(loading)
        os._exit(0 if os.read(loaded, 1) else 1)
    os.close(loaded)
    os.setsid()

    channel = Channel("guest_tools")
    os.write(loading, b"\n")
    os.close(loading)

    commands = Commands(lambda number: channel.send({"type": "completed", "id": number}))
    while True:
        request = channel.receive()
        if request["type"] == "shell":
            answer = commands.shell(request["id"], request["argv"])
        else:
            answer = commands.io(request["id"], request["input"])
        channel.send(answer)


class Commands:
    """The commands the host started, by the ID it gave each, until it takes their exit."""

    def __init__(self, on_complete):
        self._running = {}
        self._on_complete = on_complete

    def shell(self, number, argv):
        """Starts `argv` as command `number`, in a session of its own, without waiting on it."""
        try:
            process = subprocess.Popen(
                argv,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )
        except OSError as error:
            return {"type": "refused", "id": number, "why": error.strerror or str(error)}
        self._running[number] = Command(process, lambda: self._on_complete(number))
        return {"type": "started", "id": number}

    def io(self, number, data):
        """Gives command `number` `data` as input, and answers with what it printed since the
        last io, and its exit once all of that is handed over. Then it forgets the command."""
        command = self._running.get(number)
        if command is None:
            return {"type": "refused", "id": number, "why": f"No command {number}"}
        command.write(data)
        output, code = command.take()
        if code is not None:
            del self._running[number]
        return {"type": "io", "id": number, "output": output, "exit": code}


class Command:
    """A running command: what it printed that the host hasn't taken, kept by a thread of its
    own, and the input it hasn't taken yet."""

    def __init__(self, process, on_complete):
        self._process = process
        self._on_complete = on_complete
        os.set_blocking(process.stdin.fileno(), False)
        self._input = b""
        self._kept = threading.Condition()
        self._output = bytearray()
        # Its exit code, once it exited and all its output is kept.
        self._exit = None
        threading.Thread(target=self._read, daemon=True).start()

    def write(self, data):
        """Writes `data`, after any input it hasn't taken, as far as it takes it now, and keeps
        the rest for the next io. Once it stops reading its input, the rest is dropped."""
        self._input += data
        if not self._input:
            return
        try:
            written = os.write(self._process.stdin.fileno(), self._input)
            self._input = self._input[written:]
        except BlockingIOError:
            pass
        except BrokenPipeError:
            self._input = b""

    def take(self):
        """What it printed since the last take, up to a piece, and its exit once nothing is
        left."""
        with self._kept:
            output = bytes(self._output[:OUTPUT_PIECE])
            del self._output[:OUTPUT_PIECE]
            self._kept.notify_all()
            code = None if self._output else self._exit
        return output, code

    def _read(self):
        """Keeps what it prints, and waits while a piece is kept, so a command nobody takes from
        waits once its pipe is full too."""
        output = self._process.stdout.fileno()
        while piece := os.read(output, OUTPUT_PIECE):
            with self._kept:
                while len(self._output) >= OUTPUT_PIECE:
                    self._kept.wait()
                self._output += piece
        code = self._process.wait()
        with self._kept:
            self._exit = code if code >= 0 else 128 - code
        self._on_complete()


if __name__ == "__main__":
    main()
