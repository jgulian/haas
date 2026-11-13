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
    """Runs haas's API, a harness worker and a workspace worker in one process on the database at
    `postgres`, with the reference images, and gives a client for its API. On exit, it kills the
    process and the VMs it started."""
    subprocess.run(["cargo", "build"], cwd=ROOT, check=True)
    harness_image = _image("alpine-firecracker")
    workspace_image = _image("alpine-ubuntu")
    scratch_root = ROOT / "target/tmp"
    scratch_root.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=scratch_root) as scratch:
        certificate, key = _tunnel_certificate(Path(scratch))
        process = subprocess.Popen(
            [
                ROOT / "target/debug/haas",
                "--api",
                "--api-address",
                "127.0.0.1:0",
                "--harness",
                "--harness-slots",
                "1",
                "--workspaces",
                "--workspace-memory-gbs",
                "1",
                "--workspace-cpus",
                "1",
            ],
            env={
                **os.environ,
                "HAAS_POSTGRES_URL": postgres,
                "HAAS_TUNNEL_CERTIFICATE": str(certificate),
                "HAAS_TUNNEL_KEY": str(key),
                "HAAS_HARNESS_IMAGE": str(harness_image),
                "HAAS_WORKSPACE_IMAGE": str(workspace_image),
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


def _image(name: str) -> Path:
    """The reference image `images/<name>/build.sh` builds in `target/images/<name>`, built when
    it's out of date."""
    path = ROOT / "target/images" / name
    subprocess.run([ROOT / "images" / name / "build.sh", path], check=True)

    return path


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
