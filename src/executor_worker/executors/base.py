"""One execution environment for the lifetime of a coordinator session."""

from abc import ABC, abstractmethod
from fastapi import Response
from src.shared.models import ToolData, WorkspaceMetadata


class Executor(ABC):
    @abstractmethod
    def create_workspace(self, repository_url: str | None) -> None:
        """Create an empty workspace or clone the supplied repository."""
        raise NotImplementedError

    @abstractmethod
    def metadata(self) -> WorkspaceMetadata:
        raise NotImplementedError

    @abstractmethod
    def execute_tool(self, body: ToolData) -> Response:
        """Return a JSON result or a streaming response."""
        raise NotImplementedError

    @abstractmethod
    def delete_workspace(self) -> None:
        raise NotImplementedError
