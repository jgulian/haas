import io
import json
import os
import subprocess
import tarfile
from dataclasses import dataclass
from pathlib import Path
from uuid import uuid4

import pytest
from support.llm import MockLLM

ROOT = Path(__file__).resolve().parents[4]


def pytest_addoption(parser):
    parser.addoption(
        "--run-containers", action="store_true", help="Run Docker-backed SDK tests"
    )
    parser.addoption(
        "--run-qemu", action="store_true", help="Also run the real QEMU SDK test"
    )
    parser.addoption(
        "--haas-image", help="Use an already built HaaS image instead of building"
    )


def pytest_collection_modifyitems(config, items):
    for item in items:
        if "qemu" in item.keywords and not config.getoption("--run-qemu"):
            item.add_marker(
                pytest.mark.skip(reason="Pass --run-qemu and set HAAS_QEMU_IMAGE")
            )
        elif "containers" in item.keywords and not (
            config.getoption("--run-containers") or config.getoption("--run-qemu")
        ):
            item.add_marker(pytest.mark.skip(reason="Pass --run-containers"))


@pytest.fixture(scope="session")
def haas_image(pytestconfig):
    configured = pytestconfig.getoption("--haas-image")
    if configured:
        yield configured
        return

    # Use the CLI's BuildKit/cache/auth handling; Testcontainers owns runtime resources.
    tag = f"haas-pytest:{uuid4().hex}"
    try:
        subprocess.run(
            ["docker", "build", "-f", "infra/docker/Dockerfile", "-t", tag, "."],
            cwd=ROOT,
            check=True,
        )
        yield tag
    finally:
        subprocess.run(["docker", "image", "rm", tag], check=False)


def container_url(container, port):
    return (
        f"http://{container.get_container_host_ip()}:{container.get_exposed_port(port)}"
    )


@pytest.fixture
def haas_url(haas_image):
    from testcontainers.core.container import DockerContainer
    from testcontainers.core.wait_strategies import LogMessageWaitStrategy

    with (
        DockerContainer(haas_image)
        .with_exposed_ports(8787)
        .waiting_for(
            LogMessageWaitStrategy("HaaS listening on").with_startup_timeout(60)
        ) as server
    ):
        yield container_url(server, 8787)


@dataclass
class QemuEnvironment:
    url: str
    model: MockLLM
    archive: Path


@pytest.fixture
def qemu_environment(haas_image, tmp_path):
    from testcontainers.core.container import DockerContainer
    from testcontainers.core.network import Network
    from testcontainers.core.wait_strategies import LogMessageWaitStrategy

    image = os.environ.get("HAAS_QEMU_IMAGE")
    if not image:
        pytest.fail(
            "--run-qemu requires HAAS_QEMU_IMAGE pointing to a prepared image directory"
        )
    image = Path(image).resolve()
    for name in ("base.qcow2", "seed.img", "id_ed25519", "metadata.json"):
        if not (image / name).is_file():
            pytest.fail(f"Missing QEMU image input: {image / name}")

    archive = tmp_path / "workspace.tar.gz"
    content = b"Hello from QEMU\n"
    with tarfile.open(archive, "w:gz") as tar:
        entry = tarfile.TarInfo("input.txt")
        entry.size = len(content)
        tar.addfile(entry, io.BytesIO(content))

    with Network() as network:
        model = (
            DockerContainer("python:3.12-slim")
            .with_network(network)
            .with_network_aliases("model")
            .with_volume_mapping(
                str(Path(__file__).parents[1] / "support" / "llm"), "/llm", "ro"
            )
            .with_command("python -u -m llm")
            .with_kwargs(working_dir="/")
            .with_exposed_ports(8000)
            .waiting_for(
                LogMessageWaitStrategy("Mock LLM ready").with_startup_timeout(60)
            )
        )
        with model:
            config = {
                "autoupdate": False,
                "share": "disabled",
                "model": "mock/mock",
                "small_model": "mock/mock",
                "provider": {
                    "mock": {
                        "npm": "@ai-sdk/openai-compatible",
                        "name": "mock",
                        "options": {
                            "baseURL": "http://model:8000/v1",
                            "apiKey": "mock",
                        },
                        "models": {
                            "mock": {
                                "name": "mock",
                                "limit": {"context": 32000, "output": 1000},
                            }
                        },
                    }
                },
            }
            server = (
                DockerContainer(haas_image)
                .with_network(network)
                .with_exposed_ports(8787)
                .with_volume_mapping(str(image), "/app/.haas/alpine", "ro")
                .with_env("HAAS_QEMU_ACCELERATOR", "tcg")
                .with_env("OPENCODE_CONFIG_CONTENT", json.dumps(config))
                .waiting_for(
                    LogMessageWaitStrategy("HaaS listening on").with_startup_timeout(60)
                )
            )
            with server:
                try:
                    yield QemuEnvironment(
                        container_url(server, 8787),
                        MockLLM(container_url(model, 8000)),
                        archive,
                    )
                finally:
                    stdout, stderr = server.get_logs()
                    print(
                        stdout.decode(errors="replace"), stderr.decode(errors="replace")
                    )
