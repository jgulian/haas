"""Executor workspace and streaming tool API skeleton."""

from fastapi import HTTPException, Response
from fastapi.responses import StreamingResponse
from src.shared.api_defaults import app, STREAM_RESPONSE
from src.shared.models import ToolData, WorkspaceCreate, WorkspaceMetadata


def create_app():
    application = app("HaaS executor")

    @application.put(
        "/workspaces/{session_id}",
        status_code=204,
        response_class=Response,
        operation_id="create_workspace",
    )
    def create_workspace(session_id: str, body: WorkspaceCreate):
        """Create a workspace from the supplied Git repository URL."""
        raise HTTPException(501, "Executor workspace creation is not implemented")

    @application.post(
        "/sessions/{session_id}/tools",
        response_class=StreamingResponse,
        responses=STREAM_RESPONSE,
        operation_id="execute_tool",
    )
    def execute_tool(session_id: str, body: ToolData):
        raise HTTPException(501, "Tool execution streaming is not implemented")

    @application.get(
        "/sessions/{session_id}/metadata",
        response_model=WorkspaceMetadata,
        operation_id="workspace_metadata",
    )
    def metadata(session_id: str):
        raise HTTPException(501, "Workspace metadata is not implemented")

    return application
