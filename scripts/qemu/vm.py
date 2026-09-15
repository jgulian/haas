"""Boot one local Ubuntu VM and interact over SSH and QMP (Linux x86-64)."""

import argparse
import json
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from src.executor_worker.executors.qemu import prepare, qmp, running_vm, wait_ready  # noqa: E402
from src.executor_worker.executors.qemu.vm import ssh_command  # noqa: E402

STATE = ROOT / ".haas/qemu"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-dir", type=Path, default=STATE)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("prepare")
    launch = commands.add_parser("start")
    launch.add_argument("--ssh-port", type=int, default=2222)
    launch.add_argument("--accel", choices=("kvm", "tcg"), default="kvm")
    shell = commands.add_parser("ssh")
    shell.add_argument(
        "remote_command", nargs="?", help="One quoted guest shell command"
    )
    commands.add_parser("wait", help="Wait up to 180 seconds for SSH and cloud-init")
    for name in ("status", "pause", "resume", "shutdown"):
        commands.add_parser(name)
    args = parser.parse_args()
    state = args.state_dir.resolve()
    if args.command == "prepare":
        prepare(state)
    elif args.command == "start":
        if not 1024 <= args.ssh_port <= 65535:
            parser.error("--ssh-port must be between 1024 and 65535")
        print(
            f"Starting VM; SSH port {args.ssh_port}; serial log: {state / 'serial.log'}"
        )
        print("Use shutdown from another terminal for a clean exit.", flush=True)
        try:
            with running_vm(state, args.ssh_port, args.accel) as process:
                return process.wait()
        except KeyboardInterrupt:
            return 130
    elif args.command in ("ssh", "wait"):
        command = ssh_command(state)
        if args.command == "ssh":
            return subprocess.call(
                command + ([args.remote_command] if args.remote_command else [])
            )
        wait_ready(state)
        print("Guest is ready for SSH commands")
    else:
        command = {
            "status": "query-status",
            "pause": "stop",
            "resume": "cont",
            "shutdown": "system_powerdown",
        }[args.command]
        print(json.dumps(qmp(state, command)))
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, RuntimeError, ValueError, subprocess.CalledProcessError) as error:
        print(f"Error: {error}", file=sys.stderr)
        sys.exit(1)
