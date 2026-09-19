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
def server_process(
    command, environment, directory, name, ready_prefix
) -> Generator[str, None, None]:
    log_path = directory / f"{name}.log"
    process = None
    try:
        with log_path.open("w") as log:
            process = subprocess.Popen(
                [str(argument) for argument in command],
                cwd=ROOT,
                env=environment,
                stdout=log,
                stderr=subprocess.STDOUT,
            )
        deadline = monotonic() + 60
        while monotonic() < deadline:
            text = log_path.read_text()
            if process.poll() is not None:
                raise RuntimeError(f"{name} exited during startup:\n{text}")
            match = re.search(
                re.escape(ready_prefix) + r" (http://127\.0\.0\.1:\d+)", text
            )
            if match:
                yield match[1]
                return
            sleep(0.05)
        raise TimeoutError(f"{name} startup timed out:\n{log_path.read_text()}")
    finally:
        if process is not None and process.poll() is None:
            process.send_signal(signal.SIGINT)
            try:
                process.wait(timeout=20)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        if log_path.exists():
            print(log_path.read_text())


@contextmanager
def model_server() -> Generator[str, None, None]:
    model = Server(("127.0.0.1", 0))
    thread = Thread(target=model.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{model.server_port}"
    finally:
        model.shutdown()
        thread.join()
        model.server_close()


def clean_environment():
    # Keep caller credentials/runtime settings, but isolate Haas backend selection.
    return {
        key: value for key, value in os.environ.items() if not key.startswith("HAAS_")
    }


@contextmanager
def local_environment(
    binary: Path, archive: Path, scenario: Path, directory: Path
) -> Generator[Environment, None, None]:
    with model_server() as model_url:
        environment = clean_environment()
        environment.update(
            {
                "HAAS_HOST": "127.0.0.1",
                "HAAS_PORT": "0",
                "HAAS_STATE_DIR": str(directory / "state"),
                "HAAS_VM_SCENARIO": str(scenario),
                "OPENCODE_CONFIG_CONTENT": json.dumps(model_config(model_url)),
            }
        )
        with server_process(
            [binary], environment, directory, "server", "HaaS listening on"
        ) as url:
            yield Environment(url, MockLLM(model_url), archive)


@dataclass
class RemoteEnvironment(Environment):
    workspace_url: str
    workspace_state: Path
    harness_state: Path


@contextmanager
def remote_environment(
    binary: Path,
    workspace_binary: Path,
    archive: Path,
    scenario: Path,
    directory: Path,
) -> Generator[RemoteEnvironment, None, None]:
    workspace_state = directory / "workspace-state"
    harness_state = directory / "harness-state"
    database = directory / "shared.sqlite"
    worker_environment = clean_environment()
    worker_environment["HAAS_VM_SCENARIO"] = str(scenario)
    with (
        server_process(
            [
                workspace_binary,
                "--host",
                "127.0.0.1",
                "--port",
                "0",
                "--state-dir",
                workspace_state,
                "--database",
                database,
            ],
            worker_environment,
            directory,
            "workspace-server",
            "Haas workspace server listening on",
        ) as workspace_url,
        model_server() as model_url,
    ):
        environment = clean_environment()
        environment["OPENCODE_CONFIG_CONTENT"] = json.dumps(model_config(model_url))
        with server_process(
            [
                binary,
                "--host",
                "127.0.0.1",
                "--port",
                "0",
                "--state-dir",
                harness_state,
                "--database",
                database,
                "--workspace-url",
                workspace_url,
            ],
            environment,
            directory,
            "server",
            "HaaS listening on",
        ) as url:
            yield RemoteEnvironment(
                url,
                MockLLM(model_url),
                archive,
                workspace_url,
                workspace_state,
                harness_state,
            )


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
