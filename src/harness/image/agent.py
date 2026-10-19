"""The harness microVM's agent: how the harness manager starts commands in the guest and reaches
it. It listens on vsock, and each connection carries one request, a JSON line, and gets one JSON
line back. What follows that line depends on the request:

- Run: {"argv": [...], "env": {...}, "cwd": "/root", "stdin": ""}, where every key but `argv` is
  optional and `env` adds to the agent's own environment. The answer is
  {"exit_code": 0, "stdout": "...", "stderr": "..."}, or {"error": "..."} when the command could
  not start, and the connection closes.
- Stream: the same with "stream": true and no `stdin`. The answer is {"started": true}, after
  which the connection is the process's standard input and output, raw, until the process
  exits, which closes it. Closing it first kills the process. Its standard error goes to the
  console.
- Forward: {"forward": <port>}. The agent listens on the guest's 127.0.0.1:<port> and carries
  each connection to the host's vsock port of the same number, for as long as the guest runs.
  The answer is {"forwarding": <port>}, once it listens.
- Mirror: {"mirror": <directory>, "names": [...]}, where `names` are entries of the directory:
  files, or directories followed at any depth. The answer is {"watching": true}, once every
  change from then on is watched; then each change to a file comes as a line
  {"path": <relative to the directory>, "offset": <n>, "data": <base64>}, meaning the file is now
  its first `offset` bytes followed by `data`. A file's content before the answer is not sent.

Both of its vsock ports come from the kernel command line, as `haas.agent_port` and
`haas.ready_port`. Once it listens on the first, it connects to the host on the second and closes
the connection: that is how the harness manager learns the guest is up, without polling.

It runs nothing on its own and knows nothing about either harness.
"""

import base64
import ctypes
import json
import os
import socket
import struct
import subprocess
import sys
import threading

# The inotify events a mirror follows, and the flag on an event about a directory.
IN_MODIFY = 0x2
IN_CLOSE_WRITE = 0x8
IN_MOVED_TO = 0x80
IN_CREATE = 0x100
IN_ISDIR = 0x40000000
WATCHED = IN_MODIFY | IN_CLOSE_WRITE | IN_MOVED_TO | IN_CREATE


def answer(request: dict) -> dict:
    try:
        completed = subprocess.run(
            request["argv"],
            input=request.get("stdin", "").encode(),
            capture_output=True,
            check=False,
            cwd=request.get("cwd", "/root"),
            env={**os.environ, **request.get("env", {})},
        )
    except (OSError, KeyError, TypeError) as error:
        return {"error": f"{type(error).__name__}: {error}"}
    return {
        "exit_code": completed.returncode,
        "stdout": completed.stdout.decode(errors="replace"),
        "stderr": completed.stderr.decode(errors="replace"),
    }


def send_line(stream, message: dict) -> None:
    stream.write(json.dumps(message).encode() + b"\n")
    stream.flush()


def copy(source, destination) -> None:
    """Copies bytes from `source`'s `read1` to `destination`'s `sendall` until `source` ends."""
    while chunk := source.read1(1 << 16):
        destination.sendall(chunk)


def stream_process(request: dict, stream, connection: socket.socket) -> None:
    try:
        process = subprocess.Popen(
            request["argv"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            cwd=request.get("cwd", "/root"),
            env={**os.environ, **request.get("env", {})},
        )
    except (OSError, KeyError, TypeError) as error:
        send_line(stream, {"error": f"{type(error).__name__}: {error}"})
        return
    send_line(stream, {"started": True})

    def from_host() -> None:
        try:
            while chunk := stream.read1(1 << 16):
                process.stdin.write(chunk)
                process.stdin.flush()
        except OSError:
            pass
        process.kill()

    threading.Thread(target=from_host, daemon=True).start()
    try:
        copy(process.stdout, connection)
    except OSError:
        pass
    process.kill()
    process.wait()


def forward(port: int) -> None:
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(("127.0.0.1", port))
    listener.listen()

    def carry(guest: socket.socket) -> None:
        with guest, socket.socket(socket.AF_VSOCK, socket.SOCK_STREAM) as host:
            try:
                host.connect((socket.VMADDR_CID_HOST, port))
            except OSError:
                return
            one_way = threading.Thread(target=pipe, args=(host, guest), daemon=True)
            one_way.start()
            pipe(guest, host)
            one_way.join()

    def accept() -> None:
        while True:
            guest, _ = listener.accept()
            threading.Thread(target=carry, args=(guest,), daemon=True).start()

    threading.Thread(target=accept, daemon=True).start()


def pipe(source: socket.socket, destination: socket.socket) -> None:
    """Copies `source` to `destination`, then ends `destination`'s writing half."""
    try:
        while chunk := source.recv(1 << 16):
            destination.sendall(chunk)
        destination.shutdown(socket.SHUT_WR)
    except OSError:
        pass


class Mirror:
    """The files under one directory's named entries, watched with inotify."""

    def __init__(self, root: str, names: list) -> None:
        self.libc = ctypes.CDLL(None, use_errno=True)
        self.fd = self.libc.inotify_init1(os.O_CLOEXEC)
        if self.fd < 0:
            raise OSError(ctypes.get_errno(), "inotify_init1")
        self.root = root
        self.names = set(names)
        # The directory each watch is on, by its descriptor.
        self.directories = {}
        # How many bytes of each file were sent, by path.
        self.sent = {}
        self.watch(root)
        for name in names:
            path = os.path.join(root, name)
            if os.path.isdir(path):
                self.watch_tree(path, send=False)
            elif os.path.isfile(path):
                self.sent[path] = os.path.getsize(path)

    def watch(self, directory: str) -> None:
        descriptor = self.libc.inotify_add_watch(self.fd, directory.encode(), WATCHED)
        if descriptor < 0:
            raise OSError(ctypes.get_errno(), f"inotify_add_watch {directory}")
        self.directories[descriptor] = directory

    def watch_tree(self, directory: str, send: bool):
        """Watches `directory` and every directory under it. Its files count as sent whole, or
        with `send`, as new; the changes for them are returned."""
        self.watch(directory)
        changes = []
        for entry in sorted(os.listdir(directory)):
            path = os.path.join(directory, entry)
            if os.path.isdir(path):
                changes.extend(self.watch_tree(path, send))
            elif send:
                self.sent[path] = 0
                changes.extend(self.change(path))
            else:
                self.sent[path] = os.path.getsize(path)
        return changes

    def followed(self, path: str) -> bool:
        relative = os.path.relpath(path, self.root)
        return relative.split(os.sep)[0] in self.names

    def change(self, path: str):
        """What `path` gained since it was last sent, as a list of at most one change."""
        try:
            with open(path, "rb") as file:
                size = os.fstat(file.fileno()).st_size
                offset = self.sent.get(path, 0)
                if size < offset:
                    offset = 0
                file.seek(offset)
                data = file.read()
        except (FileNotFoundError, IsADirectoryError):
            return []
        if not data and offset == self.sent.get(path):
            return []
        self.sent[path] = offset + len(data)
        return [
            {
                "path": os.path.relpath(path, self.root),
                "offset": offset,
                "data": base64.b64encode(data).decode(),
            }
        ]

    def changes(self):
        """Waits for the next inotify events and returns the changes they make."""
        buffer = os.read(self.fd, 1 << 16)
        changes = []
        position = 0
        while position < len(buffer):
            descriptor, mask, _, length = struct.unpack_from("iIII", buffer, position)
            name = buffer[position + 16 : position + 16 + length].rstrip(b"\0").decode()
            position += 16 + length
            directory = self.directories.get(descriptor)
            if directory is None or not name:
                continue
            path = os.path.join(directory, name)
            if not self.followed(path):
                continue
            if mask & IN_ISDIR:
                if mask & (IN_CREATE | IN_MOVED_TO):
                    changes.extend(self.watch_tree(path, send=True))
                continue
            if mask & (IN_CREATE | IN_MOVED_TO):
                self.sent[path] = 0
            changes.extend(self.change(path))
        return changes


def mirror(request: dict, stream) -> None:
    watched = Mirror(request["mirror"], request["names"])
    send_line(stream, {"watching": True})
    while True:
        for change in watched.changes():
            send_line(stream, change)


def serve(connection: socket.socket) -> None:
    with connection, connection.makefile("rwb") as stream:
        line = stream.readline()
        try:
            request = json.loads(line)
        except json.JSONDecodeError as error:
            send_line(stream, {"error": f"The request is not JSON: {error}"})
            return
        try:
            if request.get("stream"):
                stream_process(request, stream, connection)
            elif "forward" in request:
                forward(request["forward"])
                send_line(stream, {"forwarding": request["forward"]})
            elif "mirror" in request:
                mirror(request, stream)
            else:
                send_line(stream, answer(request))
        except (OSError, KeyError, TypeError) as error:
            try:
                send_line(stream, {"error": f"{type(error).__name__}: {error}"})
            except OSError:
                pass


def boot_parameter(name: str) -> int:
    """The integer the harness manager set as `haas.<name>` on the kernel command line."""
    with open("/proc/cmdline") as cmdline:
        parameters = dict(
            word.split("=", 1) for word in cmdline.read().split() if "=" in word
        )
    return int(parameters[f"haas.{name}"])


def main() -> None:
    port = boot_parameter("agent_port")
    listener = socket.socket(socket.AF_VSOCK, socket.SOCK_STREAM)
    listener.bind((socket.VMADDR_CID_ANY, port))
    listener.listen()
    print(f"haas agent listening on vsock port {port}", file=sys.stderr, flush=True)
    with socket.socket(socket.AF_VSOCK, socket.SOCK_STREAM) as ready:
        ready.connect((socket.VMADDR_CID_HOST, boot_parameter("ready_port")))
    while True:
        connection, _ = listener.accept()
        threading.Thread(target=serve, args=(connection,), daemon=True).start()


if __name__ == "__main__":
    main()
