"""HTTP routes for a harness injected by the worker entry point."""

from contextlib import asynccontextmanager
from collections.abc import AsyncGenerator
import asyncio
import requests
from fastapi import Request, Response, Query, HTTPException
from fastapi.responses import JSONResponse, StreamingResponse
from src.shared.api_defaults import app, STREAM_RESPONSE
from src.shared.models import Message
from .harnesses.base import Harness, SessionBusy, SessionNotFound
from .sessions import Sessions


def create_app(harness: Harness):
    sessions = Sessions(harness)

    @asynccontextmanager
    async def lifespan(_app) -> AsyncGenerator[None]:
        try:
            yield
        finally:
            await asyncio.to_thread(sessions.close)

    application = app("HaaS harness")
    application.router.lifespan_context = lifespan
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
        sessions.create(session_id)
        return Response(status_code=204)

    @application.delete(
        "/workspaces/{session_id}",
        status_code=204,
        response_class=Response,
        operation_id="delete_workspace",
    )
    def delete_workspace(session_id: str):
        sessions.delete(session_id)
        return Response(status_code=204)

    @application.post(
        "/sessions/{session_id}/messages",
        status_code=202,
        response_class=Response,
        operation_id="send_message",
    )
    def send_message(session_id: str, body: Message):
        sessions.send(session_id, body.message)
        return Response(status_code=202)

    @application.get(
        "/sessions/{session_id}/events",
        response_class=StreamingResponse,
        responses=STREAM_RESPONSE,
        operation_id="listen",
    )
    def listen(session_id: str, after: int = Query(default=0, ge=0)):
        try:
            stream = sessions.listen(session_id, after)
        except ValueError as error:
            raise HTTPException(409, str(error)) from error

        async def encode():
            async for event in stream:
                if event is None:
                    yield ": keepalive\n\n"
                    continue
                yield f"id: {event.id}\ndata: {event.model_dump_json()}\n\n"

        return StreamingResponse(
            encode(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache"},
        )

    return application
