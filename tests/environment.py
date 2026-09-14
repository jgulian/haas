"""Handles exposed by the running HaaS test environment."""

from dataclasses import dataclass
from pathlib import Path
from src.coordinator.database import MemoryDatabase
from src.replay import MockLLMServer


@dataclass(frozen=True)
class HaasEnvironment:
    coordinator_url: str
    executor_url: str
    harness_url: str
    database: MemoryDatabase
    mock_llm: MockLLMServer
    workspaces_dir: Path
