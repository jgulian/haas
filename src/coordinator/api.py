"""External workspace API and internal streaming proxy contracts."""

import requests

from fastapi import APIRouter, HTTPException, Response
from fastapi.responses import StreamingResponse
from src.shared.api_defaults import app, STREAM_RESPONSE
from src.shared.models import (
    Message,
    WorkspaceCreate,
    SessionCreate,
    SessionCreated,
)
from .database import Database, Session
from .discovery import WorkerDiscovery
from .routers import executor, llm
from .routers.llm import LLMConfig


def create_app(database: Database, discovery: WorkerDiscovery, llm_config: LLMConfig):
    application = app("HaaS coordinator")
    application.state.discovery = discovery
    application.description = (
        "Session creation assigns workers and requests workspace creation. "
        "Internal callbacks resolve harness sessions and forward to the provider or executor."
    )
    external = APIRouter(tags=["external"])

    @external.post(
        "/sessions",
        response_model=SessionCreated,
        status_code=201,
        operation_id="create_session",
    )
    def create_session(body: SessionCreate):
        """Assign workers and ask them to create the session's workspaces."""
        # Select workers and resolve their addresses.
        harness_id = discovery.get_worker("harness")
        executor_id = discovery.get_worker("executor")

        if harness_id is None or executor_id is None:
            raise HTTPException(503, "A harness and executor worker must be registered")

        harness_url = discovery.get_worker_url(harness_id)
        executor_url = discovery.get_worker_url(executor_id)

        # Save the session with its worker assignments.
        session = Session(
            harness_worker_id=harness_id,
            executor_worker_id=executor_id,
            model=body.model,
            small_model=body.small_model or body.model,
        )
        session_id = database.add_session(session)

        try:
            # Give the repository URL to the executor.
            executor_response = requests.put(
                f"{executor_url.rstrip('/')}/workspaces/{session_id}",
                json=WorkspaceCreate(repository_url=body.repository_url).model_dump(),
                timeout=120,
            )
            executor_response.raise_for_status()

            # Initialize the harness using the same session ID.
            harness_response = requests.put(
                f"{harness_url.rstrip('/')}/workspaces/{session_id}",
                timeout=120,
            )
            harness_response.raise_for_status()

        except (requests.RequestException, ValueError) as error:
            raise HTTPException(
                502, f"Worker workspace creation failed: {error}"
            ) from error

        return SessionCreated(session_id=str(session_id))

    @external.post(
        "/sessions/{session_id}/messages",
        response_class=StreamingResponse,
        responses=STREAM_RESPONSE,
        operation_id="send_message",
    )
    def send_message(session_id: str, body: Message):
        raise HTTPException(501, "Message streaming is not implemented")

    @external.delete(
        "/sessions/{session_id}",
        status_code=204,
        response_class=Response,
        operation_id="delete_session",
    )
    def delete_session(session_id: str):
        raise HTTPException(501, "Session teardown is not implemented")

    application.include_router(external)
    application.include_router(llm.create_router(database, llm_config))
    application.include_router(executor.create_router(database, discovery))
    discovery.install_routes(application)
    return application
