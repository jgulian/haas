"""Worker-local executor configuration."""

from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class ExecutorConfig:
    workspaces_dir: Path
