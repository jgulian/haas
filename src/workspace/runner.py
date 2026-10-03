"""Runs one operation on a guest command session and prints its reply as JSON.

Invoked as `python3 -c <this script> <sessions directory>` with the operation's JSON on stdin.
The `git_root` and `snapshot` operations name no session and only read the filesystem;
`snapshot` prints a gzip tarball instead of JSON.
Every command runs under a detached supervisor that owns its stdin, merges its output into
`<sessions>/<id>/output` and writes `exit` when it ends. Each operation returns quickly and is
safe to repeat, so the caller can retry one whose SSH connection failed. Standard library
only, Python 3.9 or newer.
"""

import fcntl
import json
import os
import pty
import re
import shutil
import signal
import subprocess
import sys
import tarfile
import termios
import threading
import time

CHUNK = 65536
POLL_SECONDS = 0.01


def main():
    operation = json.load(sys.stdin)
    kind = operation["op"]
    if kind == "git_root":
        json.dump(git_root(operation["directory"]), sys.stdout)
        return
    if kind == "snapshot":
        snapshot(operation["directory"], operation["include"], operation["exclude"])
        return
    directory = os.path.join(sys.argv[1], str(operation["session"]))
    if kind == "start":
        reply = start(directory, operation["request"])
    elif kind == "write":
        reply = write(directory, operation["seq"], operation["chars"])
    elif kind == "wait":
        reply = wait(directory, operation["ms"])
    elif kind == "read":
        reply = read(directory, operation["offset"])
    else:
        shutil.rmtree(directory, ignore_errors=True)
        reply = None
    json.dump(reply, sys.stdout)


def git_root(directory):
    """Returns the nearest directory at or above `directory` holding `.git`, or None."""
    current = os.path.abspath(directory)
    while True:
        if os.path.exists(os.path.join(current, ".git")):
            return current
        parent = os.path.dirname(current)
        if parent == current:
            return None
        current = parent


def snapshot(directory, include, exclude):
    """Writes a gzip tarball of the files `files` selects to stdout, named relative to
    `directory`."""
    with tarfile.open(fileobj=sys.stdout.buffer, mode="w|gz") as archive:
        for path in files(directory, include, exclude):
            archive.add(os.path.join(directory, path), arcname=path, recursive=False)


def files(directory, include, exclude):
    """Returns the paths, relative to `directory` and sorted, of its files and symbolic links
    that an `include` glob selects, or every one without any, and no `exclude` glob does.

    Globs follow `.gitignore`: `*` and `?` stay within one path segment, `**` crosses them, a
    glob with a slash before its end is anchored at `directory`, and a trailing slash matches
    only directories. A glob that matches a directory covers everything inside it.
    """
    included = [glob_pattern(glob) for glob in include]
    excluded = [glob_pattern(glob) for glob in exclude]
    found = []
    for root, directories, names in os.walk(directory):
        relative = os.path.relpath(root, directory)
        prefix = "" if relative == "." else relative.replace(os.sep, "/") + "/"
        directories[:] = [
            name
            for name in directories
            if not os.path.islink(os.path.join(root, name))
            and not matches(excluded, prefix + name, True)
        ]
        names += [
            name
            for name in os.listdir(root)
            if os.path.islink(os.path.join(root, name))
        ]
        for name in names:
            path = prefix + name
            if matches(excluded, path, False):
                continue
            if included and not covered(included, path):
                continue
            found.append(path)
    return sorted(set(found))


def glob_pattern(glob):
    """Compiles one `.gitignore`-style glob into (regex, directories only)."""
    directories_only = glob.endswith("/")
    glob = glob.rstrip("/")
    anchored = "/" in glob
    glob = glob.lstrip("/")
    regex = ""
    index = 0
    while index < len(glob):
        if glob.startswith("**/", index):
            regex += "(?:.*/)?"
            index += 3
        elif glob.startswith("**", index):
            regex += ".*"
            index += 2
        elif glob[index] == "*":
            regex += "[^/]*"
            index += 1
        elif glob[index] == "?":
            regex += "[^/]"
            index += 1
        else:
            regex += re.escape(glob[index])
            index += 1
    prefix = "" if anchored else "(?:.*/)?"
    return re.compile(prefix + regex), directories_only


def matches(patterns, path, is_directory):
    return any(
        regex.fullmatch(path) and (is_directory or not directories_only)
        for regex, directories_only in patterns
    )


def covered(patterns, path):
    """Whether a pattern matches `path` or one of the directories above it."""
    parts = path.split("/")
    ancestors = ["/".join(parts[:end]) for end in range(1, len(parts))]
    return matches(patterns, path, False) or any(
        matches(patterns, ancestor, True) for ancestor in ancestors
    )


def start(directory, request):
    """Starts the command, unless this session already exists."""
    os.makedirs(os.path.dirname(directory), exist_ok=True)
    try:
        os.mkdir(directory)
    except FileExistsError:
        return
    os.mkfifo(os.path.join(directory, "stdin"))
    open(os.path.join(directory, "output"), "wb").close()
    child = os.fork()
    if child == 0:
        try:
            os.setsid()
            if os.fork() == 0:
                null = os.open(os.devnull, os.O_RDWR)
                for descriptor in (0, 1, 2):
                    os.dup2(null, descriptor)
                supervise(directory, request)
        finally:
            os._exit(0)
    os.waitpid(child, 0)

    return


def write(directory, seq, chars):
    """Sends `chars` to the command's stdin once per `seq`."""
    written = os.path.join(directory, "written")
    if os.path.exists(written):
        with open(written) as file:
            if int(file.read()) >= seq:
                return
    try:
        # Non-blocking open fails instead of hanging once the supervisor is gone.
        fifo = os.open(os.path.join(directory, "stdin"), os.O_WRONLY | os.O_NONBLOCK)
    except OSError:
        return
    os.set_blocking(fifo, True)
    try:
        write_all(fifo, chars.encode())
    except OSError:
        pass
    os.close(fifo)
    with open(written, "w") as file:
        file.write(str(seq))

    return


def wait(directory, ms):
    """Returns whether the command exited, waiting up to `ms` for it."""
    deadline = time.monotonic() + ms / 1000
    ended = os.path.join(directory, "exit")
    while not os.path.exists(ended) and time.monotonic() < deadline:
        time.sleep(POLL_SECONDS)

    return os.path.exists(ended)


def read(directory, offset):
    """Returns the output after `offset` and, once the command exited, how it ended."""
    reply = {"exit_code": None, "timed_out": False}
    # Reading the exit first means the output read next is complete.
    ended = os.path.join(directory, "exit")
    if os.path.exists(ended):
        with open(ended) as file:
            reply = json.load(file)
    with open(os.path.join(directory, "output"), "rb") as file:
        file.seek(offset)
        data = file.read()
    reply["output"] = data.decode("utf-8", "replace")
    reply["end"] = offset + len(data)

    return reply


def supervise(directory, request):
    # Holding a write end keeps reads from seeing end-of-file between writes.
    fifo = os.open(os.path.join(directory, "stdin"), os.O_RDWR)
    output = os.open(os.path.join(directory, "output"), os.O_WRONLY | os.O_APPEND)
    tty = request.get("tty", False)
    master = None
    try:
        if tty:
            master, slave = pty.openpty()
            process = subprocess.Popen(
                request["argv"],
                cwd=request["workdir"],
                stdin=slave,
                stdout=slave,
                stderr=slave,
                start_new_session=True,
                # The supervisor starts its threads only after this spawn.
                preexec_fn=lambda: fcntl.ioctl(0, termios.TIOCSCTTY, 0),  # noqa: PLW1509
            )
            os.close(slave)
        else:
            process = subprocess.Popen(
                request["argv"],
                cwd=request["workdir"],
                stdin=subprocess.PIPE,
                stdout=output,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )
    # Any failure to start still has to end the session, or waiting on it never stops.
    except Exception as error:  # noqa: BLE001
        write_all(output, f"{error}\n".encode())
        finish(directory, 127, False)
        return

    if master is not None:
        sink = master
        copier = threading.Thread(target=copy, args=(master, output))
        copier.start()
    else:
        sink = process.stdin.fileno()  # pyright: ignore[reportOptionalMemberAccess]
        copier = None
    # A command that runs to completion, or was given its stdin, sees it closed; an
    # interactive one keeps reading what `write` sends.
    closes = not tty and (
        request.get("stdin") is not None or request.get("yield_time_ms") is None
    )
    threading.Thread(
        target=forward,
        args=(fifo, sink, request.get("stdin", "").encode(), closes, process),
        daemon=True,
    ).start()

    timeout_ms = request.get("timeout_ms")
    try:
        code = process.wait(None if timeout_ms is None else timeout_ms / 1000)
        timed_out = False
    except subprocess.TimeoutExpired:
        os.killpg(process.pid, signal.SIGKILL)
        code = process.wait()
        timed_out = True
    if copier is not None:
        # Background processes may still hold the terminal open.
        copier.join(1)

    finish(directory, 128 - code if code < 0 else code, timed_out)


def forward(fifo, sink, initial, closes, process):
    """Writes the initial stdin, then either closes it or relays the FIFO into it."""
    try:
        write_all(sink, initial)
        if closes:
            process.stdin.close()
            sink = None
    except OSError:
        sink = None
    while True:
        data = os.read(fifo, CHUNK)
        if sink is not None:
            try:
                write_all(sink, data)
            except OSError:
                sink = None


def copy(master, output):
    while True:
        try:
            data = os.read(master, CHUNK)
        except OSError:
            # EIO once every holder of the terminal has closed it.
            return
        if not data:
            return
        write_all(output, data)


def finish(directory, code, timed_out):
    staged = os.path.join(directory, "exit.tmp")
    with open(staged, "w") as file:
        json.dump({"exit_code": code, "timed_out": timed_out}, file)
    os.rename(staged, os.path.join(directory, "exit"))


def write_all(descriptor, data):
    view = memoryview(data)
    while view:
        view = view[os.write(descriptor, view) :]


main()
