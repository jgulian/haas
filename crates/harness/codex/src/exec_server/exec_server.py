import os
import subprocess
import sys

server = subprocess.Popen(
    sys.argv[1:],
    stdin=subprocess.DEVNULL,
    stdout=subprocess.PIPE,
    stderr=subprocess.DEVNULL,
)
line = server.stdout.readline()
if not line.startswith(b"ws://"):
    sys.exit(server.wait() or 1)

if os.fork():
    os._exit(0)
os.setsid()
for _ in server.stdout:
    pass
