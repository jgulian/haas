import os
import subprocess
import sys

server = subprocess.Popen(
    sys.argv[1:], stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE
)
seen = []
for line in server.stderr:
    seen.append(line)
    if b"listening on" in line:
        break
else:
    sys.stdout.buffer.write(b"".join(seen))
    sys.exit(server.wait() or 1)

if os.fork():
    os._exit(0)
os.setsid()
for line in server.stderr:
    pass
