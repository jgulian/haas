"""Dispatch workspace and tool requests to each session's executor."""

import subprocess
import requests
from fastapi import Request, Response
from fastapi.responses import JSONResponse, StreamingResponse
from src.shared.api_defaults import app, PROXY_RESPONSE
from src.shared.models import ToolData, WorkspaceCreate, WorkspaceMetadata
from .sessions import ExecutorSessions


def create_app(sessions: ExecutorSessions):
    application = app("HaaS executor")
    application.description = "Each session owns one executor instance and workspace."

    @application.exception_handler(KeyError)
    async def missing(_request: Request, _error: KeyError):
        return JSONResponse(status_code=404, content={"detail": "Unknown session"})

    @application.exception_handler(NotImplementedError)
    async def unimplemented(_request: Request, error: NotImplementedError):
        return JSONResponse(status_code=501, content={"detail": str(error)})

    @application.exception_handler(ValueError)
    async def invalid(_request: Request, error: ValueError):
        return JSONResponse(status_code=409, content={"detail": str(error)})

    @application.exception_handler(requests.RequestException)
    @application.exception_handler(subprocess.SubprocessError)
    @application.exception_handler(OSError)
    @application.exception_handler(RuntimeError)
    async def failed(_request: Request, error: Exception):
        return JSONResponse(status_code=502, content={"detail": str(error)})

    @application.put(
        "/workspaces/{session_id}",
        status_code=204,
        response_class=Response,
        operation_id="create_workspace",
    )
    def create_workspace(session_id: str, body: WorkspaceCreate):
        sessions.create(session_id, body)
        return Response(status_code=204)

    @application.post(
        "/sessions/{session_id}/tools",
        response_class=StreamingResponse,
        responses=PROXY_RESPONSE,
        operation_id="execute_tool",
    )
    def execute_tool(session_id: str, body: ToolData):
        return sessions.get(session_id).execute_tool(body)

    @application.get(
        "/sessions/{session_id}/metadata",
        response_model=WorkspaceMetadata,
        operation_id="workspace_metadata",
    )
    def metadata(session_id: str):
        return sessions.get(session_id).metadata()

    @application.delete(
        "/workspaces/{session_id}",
        status_code=204,
        response_class=Response,
        operation_id="delete_workspace",
    )
    def delete_workspace(session_id: str):
        sessions.delete(session_id)
        return Response(status_code=204)

    return application
