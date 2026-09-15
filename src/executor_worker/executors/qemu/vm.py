"""Local QEMU lifecycle and SSH transport, independent of CLI and HaaS routing."""

from contextlib import contextmanager
import fcntl
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import socket
import subprocess
import time
import urllib.request

IMAGE_URL = (
    "https://cloud-images.ubuntu.com/noble/20260911/noble-server-cloudimg-amd64.img"
)
IMAGE_SHA256 = "612b2c0cc1bc413a6cb8c38fd611794caf0f2b436c50013d8b3794db12ad7354"


def require(*programs):
    missing = [name for name in programs if shutil.which(name) is None]
    if missing:
        raise RuntimeError(
            f"Missing programs: {', '.join(missing)}. See scripts/qemu/README.md."
        )


@contextmanager
def exclusive(state):
    state.mkdir(parents=True, exist_ok=True, mode=0o700)
    with (state / "vm.lock").open("w") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise RuntimeError("This VM is already running or being prepared") from None
        yield


def prepare(state: Path) -> None:
    state = state.resolve()
    require("qemu-img", "cloud-localds", "ssh-keygen")
    with exclusive(state):
        base = state / "base.qcow2"
        if not base.exists():
            partial = state / "download.partial"
            print(f"Downloading {IMAGE_URL}", flush=True)
            try:
                with urllib.request.urlopen(IMAGE_URL, timeout=60) as source:
                    with partial.open("wb") as target:
                        shutil.copyfileobj(source, target)
                verify_image(partial)
                partial.replace(base)
                base.chmod(0o444)
            finally:
                partial.unlink(missing_ok=True)
        else:
            verify_image(base)

        key = state / "id_ed25519"
        if not key.exists():
            subprocess.run(
                ["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", str(key)],
                check=True,
            )
        public_key = subprocess.check_output(
            ["ssh-keygen", "-y", "-f", str(key)], text=True
        ).strip()
        (state / "user-data").write_text(
            "#cloud-config\n"
            "users:\n"
            "  - name: haas\n"
            "    shell: /bin/bash\n"
            "    sudo: ALL=(ALL) NOPASSWD:ALL\n"
            "    lock_passwd: true\n"
            "    ssh_authorized_keys:\n"
            f"      - {public_key}\n"
            "ssh_pwauth: false\n"
            "disable_root: true\n"
        )
        (state / "meta-data").write_text(
            "instance-id: haas-qemu-prototype\nlocal-hostname: haas-vm\n"
        )
        subprocess.run(
            ["cloud-localds", "seed.img", "user-data", "meta-data"],
            cwd=state,
            check=True,
        )
        if not (state / "workspace.qcow2").exists():
            subprocess.run(
                [
                    "qemu-img",
                    "create",
                    "-f",
                    "qcow2",
                    "-F",
                    "qcow2",
                    "-b",
                    "base.qcow2",
                    "workspace.qcow2",
                    "16G",
                ],
                cwd=state,
                check=True,
            )
        print(f"Prepared {state}")


def verify_image(path):
    with path.open("rb") as image:
        checksum = hashlib.file_digest(image, "sha256").hexdigest()
    if checksum != IMAGE_SHA256:
        raise RuntimeError(f"Ubuntu image checksum mismatch: {path}")


@contextmanager
def running_vm(state: Path, port: int = 2222, accelerator: str = "kvm"):
    """Own a QEMU child and VM lock; terminate the child on context exit.

    Use QMP system_powerdown and wait for exit for graceful guest shutdown.
    Returning from this context with a live guest cuts guest power.
    """
    state = state.resolve()
    if accelerator not in ("kvm", "tcg"):
        raise ValueError("accelerator must be kvm or tcg")
    if not 1024 <= port <= 65535:
        raise ValueError("SSH port must be between 1024 and 65535")
    require("qemu-system-x86_64")
    if accelerator == "kvm":
        if platform.machine() not in ("x86_64", "AMD64") or not os.access(
            "/dev/kvm", os.R_OK | os.W_OK
        ):
            raise RuntimeError("KVM requires x86-64 and read/write access to /dev/kvm")
    for name in ("workspace.qcow2", "seed.img", "id_ed25519"):
        if not (state / name).exists():
            raise RuntimeError("Run prepare first")
    with exclusive(state):
        # The lock proves no instance launched by this script owns the stale socket.
        (state / "qmp.sock").unlink(missing_ok=True)
        (state / "ssh-port").write_text(str(port))
        command = [
            "qemu-system-x86_64",
            "-name",
            "haas-prototype",
            "-machine",
            "q35",
            "-accel",
            accelerator,
            "-m",
            "2048",
            "-smp",
            "2",
            "-drive",
            "file=workspace.qcow2,format=qcow2,if=virtio",
            "-drive",
            "file=seed.img,format=raw,if=virtio,readonly=on",
            "-netdev",
            f"user,id=net0,hostfwd=tcp:127.0.0.1:{port}-:22",
            "-device",
            "virtio-net-pci,netdev=net0",
            "-display",
            "none",
            "-monitor",
            "none",
            "-serial",
            "file:serial.log",
            "-qmp",
            "unix:qmp.sock,server=on,wait=off",
        ]
        with subprocess.Popen(command, cwd=state) as process:
            try:
                yield process
            finally:
                if process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait()
                (state / "qmp.sock").unlink(missing_ok=True)


def qmp(state: Path, command: str) -> dict:
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as connection:
        connection.settimeout(10)
        connection.connect(str(state / "qmp.sock"))
        with connection.makefile("rwb") as stream:
            greeting = json.loads(stream.readline())
            if "QMP" not in greeting:
                raise RuntimeError("Missing QMP greeting")
            for request in ("qmp_capabilities", command):
                stream.write(
                    json.dumps({"execute": request, "id": request}).encode() + b"\n"
                )
                stream.flush()
                while True:
                    line = stream.readline()
                    if not line:
                        raise RuntimeError("QMP disconnected before responding")
                    response = json.loads(line)
                    if response.get("id") == request:
                        if "error" in response:
                            raise RuntimeError(str(response["error"]))
                        break
            return response["return"]


def ssh_command(state: Path) -> list[str]:
    require("ssh")
    if not (state / "ssh-port").exists():
        raise RuntimeError("Start the VM first")
    return [
        "ssh",
        "-F",
        "/dev/null",
        "-i",
        str(state / "id_ed25519"),
        "-p",
        (state / "ssh-port").read_text().strip(),
        "-o",
        "IdentitiesOnly=yes",
        "-o",
        "BatchMode=yes",
        "-o",
        "StrictHostKeyChecking=accept-new",
        "-o",
        f"UserKnownHostsFile={state / 'known_hosts'}",
        "-o",
        "ConnectTimeout=3",
        "haas@127.0.0.1",
    ]


def wait_ready(state: Path, timeout: float = 180) -> None:
    """Wait until SSH is reachable and cloud-init has completed."""
    command = ssh_command(state)
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            result = subprocess.run(
                command + ["test -f /var/lib/cloud/instance/boot-finished"],
                capture_output=True,
                timeout=min(5, max(0.01, deadline - time.monotonic())),
            )
            if result.returncode == 0:
                return
        except subprocess.TimeoutExpired:
            pass
        time.sleep(min(1, max(0, deadline - time.monotonic())))
    raise RuntimeError(
        f"Guest was not ready within {timeout} seconds; inspect {state / 'serial.log'}"
    )


def execute(
    state: Path, command: str, timeout: float = 30
) -> subprocess.CompletedProcess[str]:
    """Run a guest shell command; return its output and exit code without retries."""
    return subprocess.run(
        ssh_command(state) + [command], capture_output=True, text=True, timeout=timeout
    )
