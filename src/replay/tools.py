"""Scripted tool results exposed through the executor HTTP contract."""

from threading import Lock
from fastapi import APIRouter, HTTPException, Response
from src.shared.models import ToolData, WorkspaceCreate, WorkspaceMetadata
from .llm import MockLLM, ReplayMismatch
from .steps import ToolFailure


class MockTools:
    def __init__(self, mock: MockLLM):
        self.mock = mock
        self._active: set[str] = set()
        self._lock = Lock()

    def router(self) -> APIRouter:
        router = APIRouter()

        def require_workspace(session_id: str):
            if session_id not in self._active:
                raise HTTPException(404, "Unknown mock workspace")

        @router.put("/workspaces/{session_id}", status_code=204)
        def create(session_id: str, body: WorkspaceCreate):
            if body.repository_url is not None:
                raise HTTPException(501, "Mock workspaces do not clone repositories")
            with self._lock:
                self._active.add(session_id)
            return Response(status_code=204)

        @router.delete("/workspaces/{session_id}", status_code=204)
        def delete(session_id: str):
            with self._lock:
                require_workspace(session_id)
                self._active.remove(session_id)
            return Response(status_code=204)

        @router.get("/sessions/{session_id}/metadata")
        def metadata(session_id: str):
            with self._lock:
                require_workspace(session_id)
            return WorkspaceMetadata(
                directory="/workspace",
                worktree="/workspace",
                is_git_repo=False,
                platform="linux",
                date="Mon Jan 01 2024",
            )

        @router.post("/sessions/{session_id}/tools")
        def execute(session_id: str, body: ToolData):
            with self._lock:
                require_workspace(session_id)
            try:
                replay = self.mock.get_session(session_id)
            except KeyError:
                raise HTTPException(409, "No replay script registered") from None
            try:
                result = replay.execute_tool(body.tool_data)
            except ReplayMismatch as error:
                raise HTTPException(409, str(error)) from error
            if isinstance(result, ToolFailure):
                raise HTTPException(500, result.message)
            return {"output": result.output}

        return router
