"""Guest tools: runs the host's commands, on the `guest_tools` channel, as root.

`src/domain/capabilities/guest_tools.rs` is the reference for the messages, and starts it after
each boot: `python3 -B guest_tools.py`. It answers one request at a time, each at once, while the
commands run beside it.

Standard library only, Python 3.9 or newer.
"""

import base64
import os
import subprocess
import threading

from channel import Channel, log

# The most bytes of output one answer carries, and the most a command's kept output holds before
# its reader waits. Base64 makes a line of them about 683 KiB.
OUTPUT_PIECE = 512 * 1024


def main():
    channel = Channel.connect("guest_tools")
    commands = Commands()
    while True:
        request = channel.receive()
        if "shell" in request:
            answer = commands.shell(request["shell"]["id"], request["shell"]["argv"])
        else:
            data = base64.b64decode(request["io"]["input"])
            answer = commands.io(request["io"]["id"], data)
        channel.send(answer)


class Commands:
    """The commands the host started, by the ID it gave each, until it takes their exit."""

    def __init__(self):
        self._running = {}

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
            return {"refused": error.strerror or str(error)}
        self._running[number] = Command(process)
        return "started"

    def io(self, number, data):
        """Gives command `number` `data` as input, and answers with what it printed since the
        last io, and its exit once all of that is handed over. Then it forgets the command."""
        command = self._running.get(number)
        if command is None:
            return {"refused": f"No command {number}"}
        command.write(data)
        output, code = command.take()
        if code is not None:
            del self._running[number]
        return {"io": {"output": base64.b64encode(output).decode(), "exit": code}}


class Command:
    """A running command: what it printed that the host hasn't taken, kept by a thread of its
    own, and the input it hasn't taken yet."""

    def __init__(self, process):
        self._process = process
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


if __name__ == "__main__":
    log("starting")
    main()
