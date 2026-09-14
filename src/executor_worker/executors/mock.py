"""Forward a session to an HTTP mock implementing the executor API."""

from urllib.parse import quote
import requests
from fastapi import Response
from src.shared.models import ToolData, WorkspaceCreate, WorkspaceMetadata
from src.shared.proxy import relay
from .base import Executor


class MockExecutor(Executor):
    def __init__(self, session_id: str, worker_url: str):
        self.session_id = session_id
        self.worker_url = worker_url.rstrip("/")

    def _url(self, path: str) -> str:
        return f"{self.worker_url}/{path}/{quote(self.session_id, safe='')}"

    def create_workspace(self, repository_url: str | None) -> None:
        # Keep the executor-compatible creation contract at the mock destination.
        body = WorkspaceCreate(repository_url=repository_url)
        with requests.put(
            self._url("workspaces"), json=body.model_dump(mode="json"), timeout=120
        ) as response:
            response.raise_for_status()

    def metadata(self) -> WorkspaceMetadata:
        with requests.get(f"{self._url('sessions')}/metadata", timeout=10) as response:
            response.raise_for_status()
            try:
                return WorkspaceMetadata.model_validate(response.json())
            except ValueError as error:
                raise RuntimeError("Invalid metadata from executor worker") from error

    def execute_tool(self, body: ToolData) -> Response:
        response = requests.post(
            f"{self._url('sessions')}/tools",
            json=body.model_dump(),
            stream=True,
            timeout=(5, 120),
        )
        return relay(response)

    def delete_workspace(self) -> None:
        with requests.delete(self._url("workspaces"), timeout=30) as response:
            response.raise_for_status()
