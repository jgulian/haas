"""Runs haas for the integration tests."""

import os
import subprocess
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from haas import Client

ROOT = Path(__file__).parents[4]


@contextmanager
def run_haas(postgres: str) -> Iterator[Client]:
    """Runs haas's API and a worker in one process on the database at `postgres`, in a container of
    its own (`scripts/run-in-container.sh`) on this machine's network, and gives a client for its
    API. On exit, it stops the container, and the VMs in it with it."""
    subprocess.run(["cargo", "build"], cwd=ROOT, check=True)
    image = ROOT / "target/images/alpine"
    subprocess.run([ROOT / "images/alpine/build.sh", image], check=True)
    scratch_root = ROOT / "target/tmp"
    scratch_root.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=scratch_root) as scratch:
        certificate, key = _tunnel_certificate(Path(scratch))
        process = subprocess.Popen(
            [
                ROOT / "scripts/run-in-container.sh",
                "env",
                f"HAAS_POSTGRES_URL={postgres}",
                f"HAAS_QEMU_IMAGE={image}",
                f"HAAS_FIRECRACKER_IMAGE={image}",
                f"HAAS_TUNNEL_CERTIFICATE={certificate}",
                f"HAAS_TUNNEL_KEY={key}",
                f"HAAS_FILE_STORE={scratch}/file-store",
                f"TMPDIR={scratch}",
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
                "HAAS_CONTAINER": f"haas-{ROOT.name}-{Path(scratch).name}",
                "HAAS_DOCKER_NETWORK": "host",
            },
            stdout=subprocess.PIPE,
            text=True,
        )
        try:
            assert process.stdout is not None
            listening = process.stdout.readline()
            assert listening.startswith("API listening on "), "haas starts its API"

            yield Client(
                f"http://{listening.removeprefix('API listening on ').strip()}"
            )
        finally:
            process.terminate()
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
