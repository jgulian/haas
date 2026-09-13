"""Route metadata and tool requests to the session's assigned executor."""

import requests
from fastapi import APIRouter, HTTPException
from fastapi.responses import StreamingResponse
from src.shared.api_defaults import PROXY_RESPONSE
from src.shared.models import MetadataRequest, ToolCall, WorkspaceMetadata
from src.shared.proxy import relay
from ..database import Database
from ..database.lookup import resolve_session
from ..discovery import WorkerDiscovery


def create_router(database: Database, discovery: WorkerDiscovery) -> APIRouter:
    router = APIRouter(prefix="/internal", tags=["executor"])

    def executor_workspace_url(session_id: str) -> str:
        numeric_id, session = resolve_session(database, session_id)
        worker_url = discovery.get_worker_url(session.executor_worker_id)
        return f"{worker_url.rstrip('/')}/sessions/{numeric_id}"

    @router.post(
        "/metadata", response_model=WorkspaceMetadata, operation_id="workspace_metadata"
    )
    def metadata(body: MetadataRequest):
        workspace_url = executor_workspace_url(body.session_id)

        try:
            with requests.get(f"{workspace_url}/metadata", timeout=10) as response:
                response.raise_for_status()
                return WorkspaceMetadata.model_validate(response.json())
        except (requests.RequestException, ValueError) as error:
            raise HTTPException(502, "Executor metadata request failed") from error

    @router.post(
        "/tools",
        response_class=StreamingResponse,
        responses=PROXY_RESPONSE,
        operation_id="proxy_tool_call",
    )
    def execute(body: ToolCall):
        workspace_url = executor_workspace_url(body.session_id)
        tool_data = body.model_dump(exclude={"session_id"})

        try:
            response = requests.post(
                f"{workspace_url}/tools",
                json={"tool_data": tool_data},
                stream=True,
                timeout=(5, 120),
            )
        except requests.RequestException as error:
            raise HTTPException(502, "Executor tool request failed") from error

        return relay(response)

    return router
