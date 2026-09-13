"""Lifetime of one OpenCode process, independent of its sessions."""

import queue
import re
import subprocess
import threading
import time
import requests
from .config import OpenCodeConfig, prepare


class OpenCodeRuntime:
    def __init__(self, config: OpenCodeConfig):
        self.config = config
        self.process: subprocess.Popen[str] | None = None
        self.url: str | None = None
        self._reader: threading.Thread | None = None

    def start(self) -> None:
        if self.process is not None:
            raise RuntimeError("OpenCode runtime is already started")

        workspace, binary, env = prepare(self.config)
        process = subprocess.Popen(
            [
                str(binary),
                "serve",
                "--hostname",
                "127.0.0.1",
                "--port",
                "0",
            ],
            cwd=workspace,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        self.process = process
        addresses: queue.Queue[str] = queue.Queue()

        def output():
            assert process.stdout is not None
            for line in process.stdout:
                print(line, end="", flush=True)
                match = re.search(r"http://127\.0\.0\.1:(\d+)", line)
                if match:
                    addresses.put(f"http://127.0.0.1:{match[1]}")

        self._reader = threading.Thread(target=output, daemon=True)
        self._reader.start()

        # Startup readiness only; no background liveness monitor.
        try:
            deadline = time.monotonic() + 60
            while time.monotonic() < deadline:
                if process.poll() is not None:
                    raise RuntimeError(
                        f"OpenCode exited with code {process.returncode}"
                    )

                if self.url is None:
                    try:
                        self.url = addresses.get(timeout=0.1)
                    except queue.Empty:
                        continue

                try:
                    response = requests.get(f"{self.url}/global/health", timeout=1)
                    response.raise_for_status()
                    if response.json().get("healthy"):
                        return
                except requests.RequestException:
                    pass
                time.sleep(0.1)

            raise RuntimeError("OpenCode did not become ready within 60 seconds")
        except BaseException:
            self.stop()
            raise

    def stop(self) -> None:
        process = self.process
        if process is None:
            return

        try:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
            if self._reader is not None:
                self._reader.join(timeout=2)
            if process.stdout is not None:
                process.stdout.close()
        finally:
            self.process = None
            self.url = None
            self._reader = None
