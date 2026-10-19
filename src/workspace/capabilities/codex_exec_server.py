"""The guest's Codex exec-server: answers the exec-server protocol Codex speaks, over the
`codex-exec-server` guest channel, without running Codex.

`src/workspace/capabilities/codex_exec_server.rs` is the reference for the messages, and
`src/harness/codex/exec_server/README.md` for the protocol. The host starts it once, after the
guest first boots, as the guest user, with the guest channels' library on PYTHONPATH:
`python3 -B -c <this> <workspace directory>`.

Each request runs in a thread of its own, so a `process/read` waiting for output holds up no
other. It answers the methods Codex uses without capability flags, and reports every flag off, so
Codex never asks for the others; those are answered with "method not found". Requests that name
Codex's sandbox run without it, as `sandboxType: "none"` reports. A process's output, exit and
close share one sequence, as Codex's own server numbers them, and its output is kept up to
`KEPT_BYTES`, dropping the oldest first.

Known gaps:
- An exited process is never forgotten, with the output it kept, where Codex's own server
  forgets it about 30 seconds after it exits.
- Nothing restarts this server if it dies: the host's later requests then wait for an answer that
  never comes.

Standard library only, Python 3.9 or newer.
"""

import base64
import fnmatch
import json
import os
import pty
import shutil
import signal
import subprocess
import sys
import threading
import time
from urllib.parse import quote, unquote, urlparse

from channel import Channel, log

CHANNEL = "codex-exec-server"
# The most characters of a message's text one part carries, so that a part fits a channel line
# however its characters encode.
PART_CHARS = 64 * 1024
# The most bytes of a process's output kept for reads, as Codex's own server keeps.
KEPT_BYTES = 1024 * 1024
# The most bytes one read from a process's output takes.
READ_BYTES = 64 * 1024
# JSON-RPC error codes, as Codex's own server uses them.
INVALID_REQUEST = -32600
METHOD_NOT_FOUND = -32601
INVALID_PARAMS = -32602
INTERNAL_ERROR = -32603
NOT_FOUND = -32004
# The variables a process inherits under `inherit: core`.
CORE_VARIABLES = [
    "HOME",
    "LOGNAME",
    "PATH",
    "SHELL",
    "USER",
    "USERNAME",
    "TMPDIR",
    "TEMP",
    "TMP",
]
# What a process's environment drops unless `ignoreDefaultExcludes` is set.
DEFAULT_EXCLUDES = ["*KEY*", "*SECRET*", "*TOKEN*"]


class Refused(Exception):
    """A request answered with a JSON-RPC error."""

    def __init__(self, code, message):
        super().__init__(message)
        self.code = code


def main():
    workspace = sys.argv[1]
    channel = Channel.connect(CHANNEL)
    server = Server(workspace)
    texts = {}
    while True:
        part = channel.receive()
        text = texts.pop(part["id"], "") + part["text"]
        if not part["last"]:
            texts[part["id"]] = text
            continue
        threading.Thread(
            target=answer,
            args=(channel, server, part["id"], json.loads(text)),
            daemon=True,
        ).start()


def answer(channel, server, identity, request):
    """Answers `request`, sent under `identity`, on `channel`."""
    try:
        response = {"id": identity, "result": server.handle(request)}
    except Refused as refused:
        response = {
            "id": identity,
            "error": {"code": refused.code, "message": str(refused)},
        }
    except FileNotFoundError as error:
        response = {"id": identity, "error": {"code": NOT_FOUND, "message": str(error)}}
    except (OSError, ValueError, KeyError, TypeError) as error:
        response = {
            "id": identity,
            "error": {"code": INTERNAL_ERROR, "message": str(error)},
        }
    text = json.dumps(response, separators=(",", ":"))
    starts = range(0, len(text), PART_CHARS)
    for start in starts:
        channel.send(
            {
                "id": identity,
                "text": text[start : start + PART_CHARS],
                "last": start == starts[-1],
            }
        )


class Server:
    """The processes Codex started, by their IDs, and the workspace directory."""

    def __init__(self, workspace):
        self.workspace = workspace
        self.lock = threading.Lock()
        self.processes = {}

    def handle(self, request):
        """The result of `request`, or a `Refused` or `OSError` for its error."""
        method = request["method"].replace("/", "_")
        handler = getattr(self, f"m_{method}", None)
        if handler is None:
            raise Refused(
                METHOD_NOT_FOUND, f"method {request['method']} is not supported"
            )
        return handler(request.get("params") or {})

    def m_environment_info(self, _params):
        shell = shutil.which("bash") or "/bin/sh"
        return {
            "shell": {"name": os.path.basename(shell), "path": shell},
            "executorVersion": "0.0.0",
            "cwd": uri(self.workspace),
            "userHomeDir": uri(os.path.expanduser("~")),
            "platformOs": "linux",
            "tempDir": uri("/tmp"),
            "capabilities": {},
        }

    def m_environment_status(self, _params):
        return {"status": "ready"}

    def m_process_start(self, params):
        if not params["argv"]:
            raise Refused(INVALID_PARAMS, "argv is empty")
        with self.lock:
            if params["processId"] in self.processes:
                raise Refused(
                    INVALID_REQUEST, f"process {params['processId']} already exists"
                )
            self.processes[params["processId"]] = Process(params)
        return {"processId": params["processId"], "sandboxType": "none"}

    def m_process_read(self, params):
        return self.process(params["processId"]).read(
            params.get("afterSeq"), params.get("maxBytes"), params.get("waitMs")
        )

    def m_process_write(self, params):
        with self.lock:
            process = self.processes.get(params["processId"])
        if process is None:
            return {"status": "unknownProcess"}
        return {
            "status": process.write(
                params["writeId"], base64.b64decode(params["chunk"])
            )
        }

    def m_process_signal(self, params):
        with self.lock:
            process = self.processes.get(params["processId"])
        if process is not None:
            process.signal(signal.SIGINT)
        return {}

    def m_process_terminate(self, params):
        with self.lock:
            process = self.processes.get(params["processId"])
        return {"running": process is not None and process.signal(signal.SIGKILL)}

    def m_fs_readFile(self, params):
        with open(path(params["path"]), "rb") as file:
            return {"dataBase64": base64.b64encode(file.read()).decode()}

    def m_fs_writeFile(self, params):
        with open(path(params["path"]), "wb") as file:
            file.write(base64.b64decode(params["dataBase64"]))
        return {}

    def m_fs_createDirectory(self, params):
        if params.get("recursive"):
            os.makedirs(path(params["path"]), exist_ok=True)
        else:
            os.mkdir(path(params["path"]))
        return {}

    def m_fs_getMetadata(self, params):
        target = path(params["path"])
        link = os.lstat(target)
        status = link if params.get("followSymlinks") is False else os.stat(target)
        return {
            "isDirectory": stat_is(status, 0o040000),
            "isFile": stat_is(status, 0o100000),
            "isSymlink": stat_is(link, 0o120000),
            "size": status.st_size,
            "createdAtMs": 0,
            "modifiedAtMs": status.st_mtime_ns // 1_000_000,
        }

    def m_fs_canonicalize(self, params):
        target = path(params["path"])
        os.stat(target)
        return {"path": uri(os.path.realpath(target))}

    def m_fs_readDirectory(self, params):
        with os.scandir(path(params["path"])) as entries:
            return {
                "entries": [
                    {
                        "fileName": entry.name,
                        "isDirectory": entry.is_dir(),
                        "isFile": entry.is_file(),
                    }
                    for entry in entries
                ]
            }

    def m_fs_remove(self, params):
        target = path(params["path"])
        try:
            if os.path.isdir(target) and not os.path.islink(target):
                if params.get("recursive"):
                    shutil.rmtree(target)
                else:
                    os.rmdir(target)
            else:
                os.remove(target)
        except FileNotFoundError:
            if not params.get("force"):
                raise
        return {}

    def m_fs_copy(self, params):
        source = path(params["sourcePath"])
        destination = path(params["destinationPath"])
        if os.path.isdir(source):
            if not params["recursive"]:
                raise Refused(INVALID_PARAMS, "copying a directory needs recursive")
            shutil.copytree(source, destination, symlinks=True)
        else:
            shutil.copy2(source, destination)
        return {}

    def m_fs_walk(self, params):
        options = params["options"]
        root = path(params["path"])
        entries, errors, directories, truncated = [], [], 1, False
        pending = [(root, 0)]
        while pending and not truncated:
            directory, depth = pending.pop(0)
            try:
                children = sorted(os.scandir(directory), key=lambda entry: entry.name)
            except OSError as error:
                errors.append({"path": uri(directory), "message": str(error)})
                continue
            for child in children:
                follow = options["followDirectorySymlinks"]
                is_directory = child.is_dir(follow_symlinks=follow)
                if not is_directory and not child.is_file():
                    continue
                if len(entries) >= options["maxEntries"]:
                    truncated = True
                    break
                kind = "directory" if is_directory else "file"
                entries.append({"path": uri(child.path), "kind": kind})
                hidden = child.name.startswith(".") and options.get(
                    "pruneHiddenDirectories"
                )
                if is_directory and not hidden and depth + 1 < options["maxDepth"]:
                    if directories >= options["maxDirectories"]:
                        truncated = True
                        continue
                    directories += 1
                    pending.append((child.path, depth + 1))
        return {"entries": entries, "errors": errors, "truncated": truncated}

    def process(self, identity):
        with self.lock:
            process = self.processes.get(identity)
        if process is None:
            raise Refused(INVALID_REQUEST, f"unknown process {identity}")
        return process


class Process:
    """One process Codex started: its output, exit and close in one sequence, for reads.

    `_changed` guards the sequence and wakes reads waiting for it."""

    def __init__(self, params):
        self._changed = threading.Condition()
        self._chunks = []
        self._kept = 0
        self._next_seq = 1
        self._exit_seq = None
        self._exit_code = None
        self._closed = False
        self._writes = set()
        argv = list(params["argv"])
        executable = argv[0]
        if params.get("arg0") is not None:
            argv[0] = params["arg0"]
        environment = combine(params.get("envPolicy"), params["env"])
        if params["tty"]:
            leader, follower = pty.openpty()
            streams = [(os.fdopen(leader, "rb", buffering=0), "pty")]
            stdio = {"stdin": follower, "stdout": follower, "stderr": follower}
        else:
            stdin = subprocess.PIPE if params.get("pipeStdin") else subprocess.DEVNULL
            stdio = {
                "stdin": stdin,
                "stdout": subprocess.PIPE,
                "stderr": subprocess.PIPE,
            }
        self._process = subprocess.Popen(
            argv,
            executable=executable,
            cwd=path(params["cwd"]),
            env=environment,
            start_new_session=True,
            **stdio,
        )
        if params["tty"]:
            os.close(follower)
            self._stdin = os.fdopen(os.dup(leader), "wb", buffering=0)
        else:
            self._stdin = self._process.stdin
            streams = [
                (self._process.stdout, "stdout"),
                (self._process.stderr, "stderr"),
            ]
        pumps = [
            threading.Thread(target=self._pump, args=stream, daemon=True)
            for stream in streams
        ]
        for pump in pumps:
            pump.start()
        threading.Thread(target=self._wait, args=(pumps,), daemon=True).start()

    def read(self, after_seq, max_bytes, wait_ms):
        """What the process did after `after_seq`, once there is something, it has closed, or
        `wait_ms` has passed."""
        deadline = time.monotonic() + (wait_ms or 0) / 1000
        after = after_seq or 0
        with self._changed:
            while not self._has_news(after):
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                self._changed.wait(remaining)
            chunks, size = [], 0
            for seq, stream, data in self._chunks:
                if seq <= after:
                    continue
                if chunks and max_bytes is not None and size + len(data) > max_bytes:
                    break
                chunks.append({"seq": seq, "stream": stream, "chunk": encode(data)})
                size += len(data)
            return {
                "chunks": chunks,
                "nextSeq": self._next_seq,
                "exited": self._exit_seq is not None,
                "exitCode": self._exit_code,
                "closed": self._closed,
                "failure": None,
                "sandboxDenied": False,
            }

    def write(self, write_id, data):
        """Writes `data` once per `write_id`, and returns the write's status."""
        if self._stdin is None:
            return "stdinClosed"
        with self._changed:
            if write_id in self._writes:
                return "accepted"
            self._writes.add(write_id)
        try:
            self._stdin.write(data)
            self._stdin.flush()
        except (BrokenPipeError, ValueError):
            return "stdinClosed"
        return "accepted"

    def signal(self, number):
        """Sends `number` to the process's group, and returns whether it was running."""
        if self._process.poll() is not None:
            return False
        try:
            os.killpg(self._process.pid, number)
        except ProcessLookupError:
            return False
        return True

    def _has_news(self, after):
        latest = self._chunks[-1][0] if self._chunks else 0
        exited = self._exit_seq is not None and self._exit_seq > after
        return latest > after or exited or self._closed

    def _pump(self, stream, name):
        while True:
            try:
                data = stream.read(READ_BYTES)
            except OSError:
                data = b""
            if not data:
                return
            with self._changed:
                self._chunks.append((self._next_seq, name, data))
                self._next_seq += 1
                self._kept += len(data)
                while self._kept > KEPT_BYTES and len(self._chunks) > 1:
                    self._kept -= len(self._chunks.pop(0)[2])
                self._changed.notify_all()

    def _wait(self, pumps):
        code = self._process.wait()
        with self._changed:
            self._exit_seq = self._next_seq
            self._next_seq += 1
            self._exit_code = code if code >= 0 else 128 - code
            self._changed.notify_all()
        for pump in pumps:
            pump.join()
        with self._changed:
            self._next_seq += 1
            self._closed = True
            self._changed.notify_all()


def combine(policy, overrides):
    """A process's environment: this server's, as `policy` filters it, then `overrides`."""
    environment = dict(os.environ)
    if policy is not None:
        if policy["inherit"] == "core":
            environment = {k: v for k, v in environment.items() if k in CORE_VARIABLES}
        elif policy["inherit"] == "none":
            environment = {}
        excludes = list(policy["exclude"])
        if not policy["ignoreDefaultExcludes"]:
            excludes += DEFAULT_EXCLUDES
        environment = {k: v for k, v in environment.items() if not matches(k, excludes)}
        environment.update(policy["set"])
        if policy["includeOnly"]:
            environment = {
                k: v
                for k, v in environment.items()
                if matches(k, policy["includeOnly"])
            }
    environment.update(overrides)
    return environment


def matches(name, patterns):
    return any(
        fnmatch.fnmatchcase(name.upper(), pattern.upper()) for pattern in patterns
    )


def stat_is(status, kind):
    return status.st_mode & 0o170000 == kind


def path(file_uri):
    """The local path a `file:` URI names."""
    parsed = urlparse(file_uri)
    if parsed.scheme != "file":
        raise Refused(INVALID_PARAMS, f"{file_uri} is not a file: URI")
    return unquote(parsed.path)


def uri(local):
    return "file://" + quote(local)


def encode(data):
    return base64.b64encode(data).decode()


if __name__ == "__main__":
    log(f"starting with {json.dumps(sys.argv[1:])}")
    main()
