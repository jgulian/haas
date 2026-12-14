"""Runs haas for the integration tests."""

import os
import signal
import subprocess
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from haas import Client

ROOT = Path(__file__).parents[4]


@contextmanager
def run_haas(postgres: str) -> Iterator[Client]:
    """Runs haas's API and a worker in one process on the database at `postgres`, and gives a
    client for its API. On exit, it kills the process and the VMs it started."""
    subprocess.run(["cargo", "build"], cwd=ROOT, check=True)
    images = ROOT / "target/images"
    # The Firecracker build also builds the QEMU image.
    subprocess.run(
        [ROOT / "images/alpine-firecracker/build.sh", images / "alpine-firecracker"],
        check=True,
    )
    scratch_root = ROOT / "target/tmp"
    scratch_root.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=scratch_root) as scratch:
        certificate, key = _tunnel_certificate(Path(scratch))
        process = subprocess.Popen(
            [
                ROOT / "target/debug/haas",
                "api-and-worker",
                "--api-address",
                "127.0.0.1:0",
                "--firecracker-memory-gb",
                "1",
                "--firecracker-cpus",
                "1",
                "--qemu-memory-gb",
                "1",
                "--qemu-cpus",
                "1",
            ],
            env={
                **os.environ,
                "HAAS_POSTGRES_URL": postgres,
                "HAAS_QEMU_IMAGE": str(images / "alpine-qemu"),
                "HAAS_FIRECRACKER_IMAGE": str(images / "alpine-firecracker"),
                "HAAS_TUNNEL_CERTIFICATE": str(certificate),
                "HAAS_TUNNEL_KEY": str(key),
                "HAAS_FILE_STORE": str(Path(scratch) / "file-store"),
                "TMPDIR": scratch,
            },
            stdout=subprocess.PIPE,
            text=True,
            start_new_session=True,
        )
        try:
            assert process.stdout is not None
            listening = process.stdout.readline()
            assert listening.startswith("API listening on "), "haas starts its API"

            yield Client(
                f"http://{listening.removeprefix('API listening on ').strip()}"
            )
        finally:
            os.killpg(process.pid, signal.SIGKILL)
            process.wait()


def _tunnel_certificate(directory: Path) -> tuple[Path, Path]:
    """A self-signed certificate for `haas`, the name tunnels connect to, and its key, as PEM files
    in `directory`."""
    certificate = directory / "tunnel.pem"
    key = directory / "tunnel.key"
    subprocess.run(
        [
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "ec",
            "-pkeyopt",
            "ec_paramgen_curve:prime256v1",
            "-noenc",
            "-subj",
            "/CN=haas",
            "-addext",
            "subjectAltName=DNS:haas",
            "-addext",
            "basicConstraints=critical,CA:FALSE",
            "-keyout",
            key,
            "-out",
            certificate,
        ],
        check=True,
        capture_output=True,
    )

    return certificate, key
