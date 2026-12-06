import os
import subprocess
import sys
import threading

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from channel import Channel

CHANNEL_NAME = "codex_app_server"


def forward_stdout(channel, server):
    for line in server.stdout:
        channel.send(line.decode("utf-8").rstrip("\r\n"))


def main():
    loaded, loading = os.pipe()
    if os.fork():
        os.close(loading)
        os._exit(0 if os.read(loaded, 1) else 1)
    os.close(loaded)
    os.setsid()

    channel = Channel(CHANNEL_NAME)
    server = subprocess.Popen(
        sys.argv[1:],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
    )
    threading.Thread(target=forward_stdout, args=(channel, server), daemon=True).start()

    os.write(loading, b"\n")
    os.close(loading)

    while True:
        message = channel.receive()
        server.stdin.write(message.encode("utf-8") + b"\n")
        server.stdin.flush()


if __name__ == "__main__":
    main()
