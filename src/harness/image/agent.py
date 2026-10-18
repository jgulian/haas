"""The harness microVM's agent: how the harness manager starts commands in the guest. It listens on
vsock, and each connection carries one request, a JSON line, and gets one JSON line back.

Request: {"argv": [...], "env": {...}, "cwd": "/root", "stdin": ""}, where every key but `argv`
is optional and `env` adds to the agent's own environment.
Response: {"exit_code": 0, "stdout": "...", "stderr": "..."}, or {"error": "..."} when the
command could not start.

Both of its vsock ports come from the kernel command line, as `haas.agent_port` and
`haas.ready_port`. Once it listens on the first, it connects to the host on the second and closes
the connection: that is how the harness manager learns the guest is up, without polling.

It runs nothing on its own and knows nothing about either harness.
"""

import json
import os
import socket
import subprocess
import sys
import threading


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


def serve(connection: socket.socket) -> None:
    with connection, connection.makefile("rwb") as stream:
        line = stream.readline()
        try:
            response = answer(json.loads(line))
        except json.JSONDecodeError as error:
            response = {"error": f"The request is not JSON: {error}"}
        stream.write(json.dumps(response).encode() + b"\n")
        stream.flush()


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
