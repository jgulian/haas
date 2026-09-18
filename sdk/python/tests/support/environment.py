"""Test-owned Haas processes/containers, both using the normal server binary."""

import json
import os
import re
import signal
import subprocess
from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from threading import Thread
from time import monotonic, sleep

from support.llm import MockLLM
from support.llm.server import Server

ROOT = Path(__file__).resolve().parents[4]


@dataclass
class Environment:
    url: str
    model: MockLLM
    archive: Path


def model_config(url):
    return {
        "autoupdate": False,
        "share": "disabled",
        "model": "mock/mock",
        "small_model": "mock/mock",
        "provider": {
            "mock": {
                "npm": "@ai-sdk/openai-compatible",
                "name": "mock",
                "options": {"baseURL": f"{url}/v1", "apiKey": "mock"},
                "models": {
                    "mock": {
                        "name": "mock",
                        "limit": {"context": 32000, "output": 1000},
                    }
                },
            }
        },
    }


def container_url(container, port):
    return (
        f"http://{container.get_container_host_ip()}:{container.get_exposed_port(port)}"
    )


@contextmanager
def local_environment(
    binary: Path, archive: Path, scenario: Path, directory: Path
) -> Generator[Environment, None, None]:
    model = Server(("127.0.0.1", 0))
    thread = Thread(target=model.serve_forever, daemon=True)
    thread.start()
    model_url = f"http://127.0.0.1:{model.server_port}"
    log_path = directory / "server.log"
    process = None
    try:
        environment = dict(os.environ)
        environment.update(
            {
                "HAAS_HOST": "127.0.0.1",
                "HAAS_PORT": "0",
                "HAAS_STATE_DIR": str(directory / "state"),
                "HAAS_VM_SCENARIO": str(scenario),
                "OPENCODE_CONFIG_CONTENT": json.dumps(model_config(model_url)),
            }
        )
        with log_path.open("w") as log:
            process = subprocess.Popen(
                [str(binary)],
                cwd=ROOT,
                env=environment,
                stdout=log,
                stderr=subprocess.STDOUT,
            )
        deadline = monotonic() + 60
        while monotonic() < deadline:
            text = log_path.read_text()
            if process.poll() is not None:
                raise RuntimeError(f"Haas exited during startup:\n{text}")
            match = re.search(r"HaaS listening on (http://127\.0\.0\.1:\d+)", text)
            if match:
                yield Environment(match[1], MockLLM(model_url), archive)
                return
            sleep(0.05)
        raise TimeoutError(f"Haas startup timed out:\n{log_path.read_text()}")
    finally:
        if process is not None and process.poll() is None:
            process.send_signal(signal.SIGINT)
            try:
                process.wait(timeout=20)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        model.shutdown()
        thread.join()
        model.server_close()
        if log_path.exists():
            print(log_path.read_text())


@contextmanager
def container_environment(
    haas_image: str,
    archive: Path,
    *,
    scenario: Path | None = None,
    image: Path | None = None,
) -> Generator[Environment, None, None]:
    from testcontainers.core.container import DockerContainer
    from testcontainers.core.network import Network
    from testcontainers.core.wait_strategies import LogMessageWaitStrategy

    with Network() as network:
        model = (
            DockerContainer("python:3.12-slim")
            .with_network(network)
            .with_network_aliases("model")
            .with_volume_mapping(str(Path(__file__).parent / "llm"), "/llm", "ro")
            .with_command("python -u -m llm")
            .with_kwargs(working_dir="/")
            .with_exposed_ports(8000)
            .waiting_for(
                LogMessageWaitStrategy("Mock LLM ready").with_startup_timeout(60)
            )
        )
        with model:
            server = (
                DockerContainer(haas_image)
                .with_network(network)
                .with_exposed_ports(8787)
                .with_env(
                    "OPENCODE_CONFIG_CONTENT",
                    json.dumps(model_config("http://model:8000")),
                )
                .waiting_for(
                    LogMessageWaitStrategy("HaaS listening on").with_startup_timeout(60)
                )
            )
            if scenario is not None:
                server.with_volume_mapping(
                    str(scenario), "/scenario.json", "ro"
                ).with_env("HAAS_VM_SCENARIO", "/scenario.json")
            else:
                assert image is not None
                server.with_volume_mapping(
                    str(image), "/app/.haas/alpine", "ro"
                ).with_env("HAAS_QEMU_ACCELERATOR", "tcg")
            with server:
                try:
                    yield Environment(
                        container_url(server, 8787),
                        MockLLM(container_url(model, 8000)),
                        archive,
                    )
                finally:
                    stdout, stderr = server.get_logs()
                    print(
                        stdout.decode(errors="replace"), stderr.decode(errors="replace")
                    )
