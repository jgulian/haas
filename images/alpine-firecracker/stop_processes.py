import os
import select
import signal

KERNEL_THREAD = 0x00200000

os.kill(-1, signal.SIGKILL)

exits = select.poll()
pending = 0
for pid in filter(str.isdigit, os.listdir("/proc")):
    if int(pid) in (1, os.getpid()):
        continue
    try:
        with open(f"/proc/{pid}/stat") as stat:
            flags = int(stat.read().rsplit(")", 1)[1].split()[6])
        if not flags & KERNEL_THREAD:
            exits.register(os.pidfd_open(int(pid)), select.POLLIN)
            pending += 1
    except (FileNotFoundError, ProcessLookupError):
        pass

while pending:
    for exited, _ in exits.poll():
        exits.unregister(exited)
        pending -= 1
