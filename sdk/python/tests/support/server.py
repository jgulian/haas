"""The real haas-api binary on a temporary SQLite file and file store."""

import json
import os
import socket
import subprocess
import time
from functools import cache
from pathlib import Path

ROOT = Path(__file__).resolve().parents[4]


@cache
def binary() -> Path:
    """Builds haas-api once per test session and returns its path."""
    build = subprocess.run(
        ["cargo", "build", "--locked", "--bin", "haas-api", "--message-format=json"],
        cwd=ROOT,
        check=True,
        stdout=subprocess.PIPE,
    )
    for line in build.stdout.decode().splitlines():
        message = json.loads(line)
        if message.get("executable") and message["target"]["name"] == "haas-api":
            return Path(message["executable"])
    raise RuntimeError("cargo built no haas-api executable")


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


class Server:
    """A haas-api process. stop() and start() restart it on the same port and database."""

    def __init__(self, directory: Path) -> None:
        self.database = directory / "haas.sqlite"
        self.store = directory / "store"
        self.port = free_port()
        self.url = f"http://127.0.0.1:{self.port}"
        self._process: subprocess.Popen[bytes] | None = None

    def start(self) -> None:
        self._process = subprocess.Popen(
            [binary()],
            env={
                **os.environ,
                "HAAS_DATABASE_URL": f"sqlite:{self.database}?mode=rwc",
                "HAAS_FILE_STORE": str(self.store),
                "HAAS_API_LISTEN": f"127.0.0.1:{self.port}",
            },
        )
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            if self._process.poll() is not None:
                raise RuntimeError(f"haas-api exited with {self._process.returncode}")
            try:
                socket.create_connection(("127.0.0.1", self.port), timeout=1).close()
                return
            except OSError:
                time.sleep(0.05)
        raise RuntimeError("haas-api didn't start listening")

    def stop(self) -> None:
        if self._process is not None:
            self._process.terminate()
            self._process.wait(timeout=10)
            self._process = None
