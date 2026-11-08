import json
import subprocess
import threading

from channel import Channel

channel = Channel.connect("codex_exec_server")
server = subprocess.Popen(
    ["/usr/local/bin/codex-exec-server", "--listen", "stdio"],
    stdin=subprocess.PIPE,
    stdout=subprocess.PIPE,
)


def send_to_host():
    for line in server.stdout:
        channel.send(json.loads(line))


threading.Thread(target=send_to_host, daemon=True).start()
while True:
    server.stdin.write(json.dumps(channel.receive()).encode() + b"\n")
    server.stdin.flush()
