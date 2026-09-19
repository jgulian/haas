import io
import json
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
from support.vm import read_input, workspace_scenario


def pytest_addoption(parser):
    parser.addoption(
        "--workspace-binary",
        help="Workspace server binary for two-process tests (defaults beside --haas-binary)",
    )
    parser.addoption(
        "--haas-binary",
        help="Run scripted integrations with a local Haas binary instead of Docker",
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
            config.getoption("--run-containers")
            or config.getoption("--run-qemu")
            or (config.getoption("--haas-binary") and "scripted" in item.keywords)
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


@pytest.fixture
def qemu_environment(request, workspace_archive):
    image = os.environ.get("HAAS_QEMU_IMAGE")
    if not image:
        pytest.fail(
            "--run-qemu requires HAAS_QEMU_IMAGE pointing to a prepared image directory"
        )
    image = Path(image).resolve()
    for name in ("base.qcow2", "seed.img", "id_ed25519", "metadata.json"):
        if not (image / name).is_file():
            pytest.fail(f"Missing QEMU image input: {image / name}")
    with container_environment(
        request.getfixturevalue("haas_image"), workspace_archive, image=image
    ) as environment:
        yield environment


@pytest.fixture
def scripted_environment(request, workspace_archive, workspace_tools, tmp_path):
    tools = getattr(request, "param", workspace_tools)
    scenario = tmp_path / "scenario.json"
    scenario.write_text(json.dumps(workspace_scenario(workspace_archive, tools)))
    binary = request.config.getoption("--haas-binary")
    if binary:
        run = local_environment(
            Path(binary).resolve(), workspace_archive, scenario, tmp_path
        )
    else:
        run = container_environment(
            request.getfixturevalue("haas_image"), workspace_archive, scenario=scenario
        )
    with run as environment:
        yield environment


@pytest.fixture
def workspace_tools():
    return [read_input()]


@pytest.fixture
def workspace_environment(request, workspace_tools):
    return request.getfixturevalue(f"{request.param}_environment")


@pytest.fixture
def remote_workspace_environment(request, workspace_archive, workspace_tools, tmp_path):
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
    scenario = tmp_path / "scenario.json"
    scenario.write_text(
        json.dumps(workspace_scenario(workspace_archive, workspace_tools))
    )
    with remote_environment(
        binary, worker, workspace_archive, scenario, tmp_path
    ) as environment:
        yield environment
