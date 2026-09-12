"""External workspace API and internal streaming proxy contracts."""

from fastapi import APIRouter, HTTPException, UploadFile, Response
from fastapi.responses import StreamingResponse
from src.shared.api_defaults import app, STREAM_RESPONSE
from src.shared.models import LLMMessages, Message, ToolData, WorkspaceCreated


def create_app():
    application = app("HaaS coordinator")
    external = APIRouter(tags=["external"])
    internal = APIRouter(prefix="/internal", tags=["internal"])

    @external.post(
        "/workspaces",
        response_model=WorkspaceCreated,
        status_code=201,
        operation_id="setup_workspace",
    )
    def setup_workspace(archive: UploadFile):
        """Upload a workspace as a .tar.gz file in the multipart archive field."""
        raise HTTPException(501, "Workspace setup is not implemented")

    @external.post(
        "/sessions/{session_id}/messages",
        response_class=StreamingResponse,
        responses=STREAM_RESPONSE,
        operation_id="send_message",
    )
    def send_message(session_id: str, body: Message):
        raise HTTPException(501, "Message streaming is not implemented")

    @external.delete(
        "/workspaces/{session_id}",
        status_code=204,
        response_class=Response,
        operation_id="teardown_workspace",
    )
    def teardown_workspace(session_id: str):
        raise HTTPException(501, "Workspace teardown is not implemented")

    @internal.post(
        "/sessions/{session_id}/llm",
        response_class=StreamingResponse,
        responses=STREAM_RESPONSE,
        operation_id="proxy_llm",
    )
    def proxy_llm(session_id: str, body: LLMMessages):
        raise HTTPException(501, "LLM streaming proxy is not implemented")

    @internal.post(
        "/sessions/{session_id}/tools",
        response_class=StreamingResponse,
        responses=STREAM_RESPONSE,
        operation_id="proxy_tool_call",
    )
    def proxy_tool_call(session_id: str, body: ToolData):
        raise HTTPException(501, "Tool streaming proxy is not implemented")

    application.include_router(external)
    application.include_router(internal)
    return application
