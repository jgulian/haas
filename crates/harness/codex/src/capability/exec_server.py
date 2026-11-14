import subprocess
import threading


def run(channel):
    server = subprocess.Popen(
        ["/usr/local/bin/codex-exec-server", "--listen", "stdio"],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
    )
    threading.Thread(target=send_to_host, args=(channel, server), daemon=True).start()
    while True:
        server.stdin.write(channel.receive().encode() + b"\n")
        server.stdin.flush()


def send_to_host(channel, server):
    for line in server.stdout:
        channel.send(line.decode().rstrip())
