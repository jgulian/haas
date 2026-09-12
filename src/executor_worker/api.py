"""Executor workspace and streaming tool API skeleton."""

from fastapi import HTTPException, UploadFile, Response
from fastapi.responses import StreamingResponse
from src.shared.api_defaults import app, STREAM_RESPONSE
from src.shared.models import ToolData


def create_app():
    application = app("HaaS executor")

    @application.put(
        "/workspaces/{session_id}",
        status_code=204,
        response_class=Response,
        operation_id="create_workspace",
    )
    def create_workspace(session_id: str, archive: UploadFile):
        """Receive a .tar.gz file in the multipart archive field."""
        raise HTTPException(501, "Executor workspace creation is not implemented")

    @application.post(
        "/sessions/{session_id}/tools",
        response_class=StreamingResponse,
        responses=STREAM_RESPONSE,
        operation_id="execute_tool",
    )
    def execute_tool(session_id: str, body: ToolData):
        raise HTTPException(501, "Tool execution streaming is not implemented")

    return application
