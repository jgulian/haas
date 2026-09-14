"""Opt-in fixtures: each test gets isolated servers, state, and replay scripts."""

from collections.abc import Iterator
from contextlib import ExitStack
from pathlib import Path
import pytest
from pydantic import HttpUrl
from src.coordinator.api import create_app as coordinator_app
from src.coordinator.database import MemoryDatabase
from src.coordinator.discovery import RegistrationDiscovery, Worker
from src.coordinator.routers.llm import LLMConfig
from src.executor_worker.api import create_app as executor_app
from src.executor_worker.config import ExecutorConfig
from src.executor_worker.sessions import ExecutorSessions
from src.harness_worker.api import create_app as harness_app
from src.harness_worker.harnesses.opencode import (
    OpenCodeConfig,
    OpenCodeHarness,
    OpenCodeRuntime,
)
from src.replay import MockLLMServer
from src.shared.server import serve
from tests.environment import HaasEnvironment


@pytest.fixture
def mock_llm() -> Iterator[MockLLMServer]:
    with MockLLMServer() as server:
        yield server


@pytest.fixture
def harness_plugin(pytestconfig: pytest.Config) -> Path:
    return pytestconfig.rootpath / ".haas/build/plugin.js"


@pytest.fixture
def haas_environment(
    tmp_path: Path,
    mock_llm: MockLLMServer,
    pytestconfig: pytest.Config,
    harness_plugin: Path,
) -> Iterator[HaasEnvironment]:
    """Run real coordinator/executor/harness APIs and OpenCode against a mock LLM.

    Requires `bun run setup` artifacts. Teardown also runs when the test fails.
    """
    project = pytestconfig.rootpath
    database = MemoryDatabase()
    discovery = RegistrationDiscovery()
    workspaces_dir = tmp_path / "workspaces"

    with ExitStack() as stack:
        coordinator_url = stack.enter_context(
            serve(
                coordinator_app(
                    database, discovery, LLMConfig(f"{mock_llm.url}/v1", None)
                )
            )
        )
        executor_url = stack.enter_context(
            serve(executor_app(ExecutorSessions(ExecutorConfig(workspaces_dir))))
        )

        harness = OpenCodeHarness(
            OpenCodeRuntime(
                OpenCodeConfig(
                    state_dir=tmp_path / "opencode",
                    binary=project / ".haas/bin/opencode",
                    plugin=harness_plugin,
                    coordinator_url=coordinator_url,
                )
            )
        )
        stack.callback(harness.stop)
        harness.start()
        harness_url = stack.enter_context(serve(harness_app(harness)))

        discovery.register(Worker(role="executor", url=HttpUrl(executor_url)))
        discovery.register(Worker(role="harness", url=HttpUrl(harness_url)))

        yield HaasEnvironment(
            coordinator_url=coordinator_url,
            executor_url=executor_url,
            harness_url=harness_url,
            database=database,
            mock_llm=mock_llm,
            workspaces_dir=workspaces_dir,
        )


@pytest.fixture
def anyio_backend():
    return "asyncio"
