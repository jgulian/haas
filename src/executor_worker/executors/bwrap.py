"""Local workspace lifecycle for the future bubblewrap executor."""

from datetime import datetime
from pathlib import Path
import shutil
import subprocess
import sys
from hashlib import sha256
from fastapi import Response
from src.shared.models import ToolData, WorkspaceMetadata
from .base import Executor


class BwrapExecutor(Executor):
    def __init__(self, session_id: str, workspaces_dir: Path):
        # Give each session a stable, filesystem-safe workspace path.
        directory_name = sha256(session_id.encode("utf-8")).hexdigest()
        self.workspace = (workspaces_dir / directory_name).resolve()

    def create_workspace(self, repository_url: str | None) -> None:
        self.workspace.parent.mkdir(parents=True, exist_ok=True)
        self.workspace.mkdir()

        try:
            if repository_url is not None:
                subprocess.run(
                    ["git", "clone", "--", repository_url, str(self.workspace)],
                    check=True,
                    capture_output=True,
                    text=True,
                    timeout=120,
                )
        except Exception:
            shutil.rmtree(self.workspace)
            raise

    def metadata(self) -> WorkspaceMetadata:
        if not self.workspace.is_dir():
            raise RuntimeError("Workspace is not created")
        return WorkspaceMetadata(
            directory=str(self.workspace),
            worktree=str(self.workspace),
            is_git_repo=(self.workspace / ".git").exists(),
            platform=sys.platform,
            date=datetime.now().astimezone().strftime("%a %b %d %Y"),
        )

    def execute_tool(self, body: ToolData) -> Response:
        raise NotImplementedError("Bubblewrap tool execution is not implemented")

    def delete_workspace(self) -> None:
        shutil.rmtree(self.workspace)
