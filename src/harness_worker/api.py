"""HTTP routes for a harness injected by the worker entry point."""

from dataclasses import asdict
import json
import requests
from fastapi import Request, Response
from fastapi.responses import JSONResponse, StreamingResponse
from starlette.background import BackgroundTask
from src.shared.api_defaults import app, STREAM_RESPONSE
from src.shared.models import Message
from .harnesses.base import Harness, SessionBusy, SessionNotFound


def create_app(harness: Harness):
    application = app("HaaS harness")
    application.description = "One harness runtime serving multiple sessions."

    @application.exception_handler(SessionNotFound)
    async def missing(_request: Request, error: SessionNotFound):
        return JSONResponse(
            status_code=404, content={"detail": f"Unknown session: {error.args[0]}"}
        )

    @application.exception_handler(SessionBusy)
    async def busy(_request: Request, error: SessionBusy):
        return JSONResponse(
            status_code=409, content={"detail": f"Session is busy: {error}"}
        )

    @application.exception_handler(requests.RequestException)
    @application.exception_handler(RuntimeError)
    async def failed(_request: Request, error: Exception):
        return JSONResponse(status_code=502, content={"detail": str(error)})

    @application.put(
        "/workspaces/{session_id}",
        status_code=204,
        response_class=Response,
        operation_id="create_workspace",
    )
    def create_workspace(session_id: str):
        harness.create_session(session_id)
        return Response(status_code=204)

    @application.delete(
        "/workspaces/{session_id}",
        status_code=204,
        response_class=Response,
        operation_id="delete_workspace",
    )
    def delete_workspace(session_id: str):
        harness.delete_session(session_id)
        return Response(status_code=204)

    @application.post(
        "/sessions/{session_id}/messages",
        response_class=StreamingResponse,
        responses=STREAM_RESPONSE,
        operation_id="send_message",
    )
    def send_message(session_id: str, body: Message):
        stream = harness.send_message(session_id, body.message)

        def encode():
            for event in stream:
                yield f"data: {json.dumps(asdict(event))}\n\n"

        return StreamingResponse(
            encode(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache"},
            background=BackgroundTask(stream.close),
        )

    return application
