"""Runs one operation on a guest command session and prints its reply as JSON.

Invoked as `python3 -c <this script> <sessions directory>` with the operation's JSON on stdin.
The `git_root` and `status` operations name no single session and only read the filesystem.
Every command runs under a detached supervisor that owns its stdin, merges its output into
`<sessions>/<id>/output` and writes `exit` when it ends. Times are the guest's `CLOCK_MONOTONIC`
in seconds, which skips the time the VM spends saved. Each operation returns quickly and is
safe to repeat, so the caller can retry one whose SSH connection failed. Standard library
only, Python 3.9 or newer.
"""

import fcntl
import json
import os
import pty
import shutil
import signal
import subprocess
import sys
import termios
import threading
import time

CHUNK = 65536
POLL_SECONDS = 0.01
# How long a command killed at its timeout gets after SIGTERM before SIGKILL.
GRACE_SECONDS = 3


def main():
    operation = json.load(sys.stdin)
    kind = operation["op"]
    if kind == "git_root":
        json.dump(git_root(operation["directory"]), sys.stdout)
        return
    if kind == "status":
        json.dump(status(sys.argv[1], operation["sessions"]), sys.stdout)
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


def status(sessions, names):
    """Returns the time now and, for each session in `names` that has exited, when it ended."""
    now = time.monotonic()
    ended = []
    for name in names:
        path = os.path.join(sessions, str(name), "exit")
        if os.path.exists(path):
            with open(path) as file:
                ended.append([name, json.load(file)["ended"]])

    return {"now": now, "ended": ended}


def start(directory, request):
    """Starts the command, unless this session already exists, and returns when it started."""
    os.makedirs(os.path.dirname(directory), exist_ok=True)
    started = os.path.join(directory, "started")
    try:
        os.mkdir(directory)
    except FileExistsError:
        with open(started) as file:
            return float(file.read())
    now = time.monotonic()
    with open(started, "w") as file:
        file.write(repr(now))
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

    return now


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
    """Returns the output after `offset` and, once the command exited, how and when it ended."""
    reply = {"exit_code": None, "timed_out": False, "ended": None}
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
        code = terminate(process)
        timed_out = True
    else:
        after_exit(process.pid, code, request["after_exit"])
    if copier is not None:
        # Background processes may still hold the terminal open.
        copier.join(1)

    finish(directory, 128 - code if code < 0 else code, timed_out)


def terminate(process):
    """SIGTERMs the command's process group, SIGKILLs it if the command still runs after
    `GRACE_SECONDS`, and returns the command's exit code."""
    signal_group(process.pid, signal.SIGTERM)
    try:
        return process.wait(GRACE_SECONDS)
    except subprocess.TimeoutExpired:
        signal_group(process.pid, signal.SIGKILL)
        return process.wait()


def after_exit(group, code, rule):
    """Applies the request's `after_exit` rule to what is left of the process group once the
    command exited with `code`, negative when a signal ended it."""
    if rule == "kill_group":
        signal_group(group, signal.SIGKILL)
    elif code > 0:
        signal_group(group, signal.SIGTERM)


def signal_group(group, number):
    try:
        os.killpg(group, number)
    except ProcessLookupError:
        # Every process in the group already exited.
        pass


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
    ended = time.monotonic()
    staged = os.path.join(directory, "exit.tmp")
    with open(staged, "w") as file:
        json.dump({"exit_code": code, "timed_out": timed_out, "ended": ended}, file)
    os.rename(staged, os.path.join(directory, "exit"))


def write_all(descriptor, data):
    view = memoryview(data)
    while view:
        view = view[os.write(descriptor, view) :]


main()
