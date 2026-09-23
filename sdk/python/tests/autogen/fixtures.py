import io
import os
import subprocess
import tarfile
from pathlib import Path
from uuid import uuid4

import pytest
from support.environment import (
    ROOT,
    container_environment,
    container_url,
    local_environment,
    remote_environment,
)


def pytest_addoption(parser):
    parser.addoption(
        "--workspace-binary",
        help="Workspace server binary for two-process tests (defaults beside --haas-binary)",
    )
    parser.addoption(
        "--haas-binary",
        help="Run QEMU integrations with a local Haas binary instead of Docker",
    )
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
        if "two_process" in item.keywords and not config.getoption("--haas-binary"):
            item.add_marker(
                pytest.mark.skip(reason="Pass --haas-binary for two-process tests")
            )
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


@pytest.fixture
def workspace_archive(tmp_path):
    archive = tmp_path / "workspace.tar.gz"
    content = b"Hello from workspace\n"
    with tarfile.open(archive, "w:gz") as tar:
        entry = tarfile.TarInfo("input.txt")
        entry.size = len(content)
        tar.addfile(entry, io.BytesIO(content))
    return archive


def qemu_image():
    image = os.environ.get("HAAS_QEMU_IMAGE")
    if not image:
        pytest.fail(
            "--run-qemu requires HAAS_QEMU_IMAGE pointing to a prepared image directory"
        )
    image = Path(image).resolve()
    for name in ("base.qcow2", "seed.img", "id_ed25519", "metadata.json"):
        if not (image / name).is_file():
            pytest.fail(f"Missing QEMU image input: {image / name}")
    return image


@pytest.fixture
def qemu_environment(request, workspace_archive, tmp_path):
    image = qemu_image()
    binary = request.config.getoption("--haas-binary")
    if binary:
        run = local_environment(
            Path(binary).resolve(), workspace_archive, image, tmp_path
        )
    else:
        run = container_environment(
            request.getfixturevalue("haas_image"), workspace_archive, image
        )
    with run as environment:
        yield environment


@pytest.fixture
def remote_workspace_environment(request, workspace_archive, tmp_path):
    binary = Path(request.config.getoption("--haas-binary")).resolve()
    configured = request.config.getoption("--workspace-binary")
    worker = (
        Path(configured).resolve()
        if configured
        else binary.with_name("workspace-server")
    )
    for executable in (binary, worker):
        if not executable.is_file() or not os.access(executable, os.X_OK):
            pytest.fail(
                f"Missing executable: {executable}; build main and workspace-server first"
            )
    with remote_environment(
        binary, worker, workspace_archive, qemu_image(), tmp_path
    ) as environment:
        yield environment
