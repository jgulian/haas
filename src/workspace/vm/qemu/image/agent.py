"""haas-agent: runs the host's commands, on the `exec` guest channel, as the guest user.

`src/workspace/vm/qemu/control/guest.rs` is the reference for the messages. Opening the channel is
the guest's readiness: the image starts the agent after cloud-init and qemu-guest-agent.

Run as root by the image's init system: `python3 -B agent.py <user>`. It writes nothing to
disk. Writing a command's stdin waits for the command to read it, which holds back the
host's later messages too, so a flood of stdin never piles up here.
"""

import base64
import json
import os
import pwd
import signal
import subprocess
import sys
import threading

from channel import Channel, log

PATH = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"

# The most output bytes one reply carries; base64 makes a line of them about 64 KiB.
CHUNK = 48 * 1024


def main():
    user = pwd.getpwnam(sys.argv[1])
    channel = Channel.connect("exec")
    stdins = {}
    while True:
        message = channel.receive()
        request = message["id"]
        if "command" in message:
            stdins[request] = start(channel, message, user)
        elif "stdin" in message:
            data = base64.b64decode(message["stdin"])
            stdins[request] = write(stdins.get(request), data)
        elif message.get("stdin_end"):
            close(stdins.pop(request, None))


def start(channel, request, user):
    """Starts `request`'s command, streams its output and exit as replies, and returns its
    stdin, or None when it couldn't start."""
    identity = request["id"]
    try:
        process = subprocess.Popen(
            ["/bin/sh", "-c", request["command"]],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            bufsize=0,
            user=user.pw_uid,
            group=user.pw_gid,
            extra_groups=[],
            umask=0o022,
            cwd=user.pw_dir,
            env={
                "HOME": user.pw_dir,
                "USER": user.pw_name,
                "LOGNAME": user.pw_name,
                "SHELL": user.pw_shell,
                "PATH": PATH,
            },
            start_new_session=True,
        )
    except OSError as error:
        message = f"haas-agent could not start the command: {error}\n".encode()
        channel.send({"id": identity, "stderr": base64.b64encode(message).decode()})
        channel.send({"id": identity, "exit": {"code": 127, "timed_out": False}})
        return None

    threading.Thread(
        target=finish,
        args=(channel, identity, process, request["timeout_ms"]),
        daemon=True,
    ).start()
    return process.stdin


def finish(channel, identity, process, timeout_ms):
    """Streams the command's output, kills it once it outlives `timeout_ms`, and sends its
    exit last."""
    pumps = [
        threading.Thread(
            target=pump, args=(channel, identity, process.stdout, "stdout")
        ),
        threading.Thread(
            target=pump, args=(channel, identity, process.stderr, "stderr")
        ),
    ]
    for thread in pumps:
        thread.start()
    try:
        process.wait(timeout=timeout_ms / 1000)
        timed_out = False
    except subprocess.TimeoutExpired:
        os.killpg(process.pid, signal.SIGKILL)
        process.wait()
        timed_out = True
    for thread in pumps:
        thread.join()
    code = process.returncode if process.returncode >= 0 else 128 - process.returncode
    channel.send({"id": identity, "exit": {"code": code, "timed_out": timed_out}})


def pump(channel, identity, stream, name):
    while chunk := stream.read(CHUNK):
        channel.send({"id": identity, name: base64.b64encode(chunk).decode()})
    stream.close()


def write(stdin, data):
    """Writes `data` to `stdin`, and returns it, or None once the command stopped reading."""
    if stdin is None:
        return None
    try:
        view = memoryview(data)
        while view:
            view = view[stdin.write(view) :]
        return stdin
    except BrokenPipeError:
        close(stdin)
        return None


def close(stdin):
    if stdin is None:
        return
    try:
        stdin.close()
    except BrokenPipeError:
        pass


if __name__ == "__main__":
    log(f"starting with {json.dumps(sys.argv[1:])}")
    main()
