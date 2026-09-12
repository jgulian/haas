"""Harness workspace and streaming message API skeleton."""

from fastapi import HTTPException, Response
from fastapi.responses import StreamingResponse
from src.shared.api_defaults import app, STREAM_RESPONSE
from src.shared.models import Message


def create_app():
    application = app("HaaS harness")

    @application.put(
        "/workspaces/{session_id}",
        status_code=204,
        response_class=Response,
        operation_id="create_workspace",
    )
    def create_workspace(session_id: str):
        raise HTTPException(501, "Harness workspace creation is not implemented")

    @application.post(
        "/sessions/{session_id}/messages",
        response_class=StreamingResponse,
        responses=STREAM_RESPONSE,
        operation_id="send_message",
    )
    def send_message(session_id: str, body: Message):
        raise HTTPException(501, "Harness message streaming is not implemented")

    return application
