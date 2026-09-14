"""OpenAI-compatible LLM callback endpoint."""

from dataclasses import dataclass
from typing import Annotated, Any
import requests
from fastapi import APIRouter, Header, HTTPException
from fastapi.responses import StreamingResponse
from src.shared.api_defaults import PROXY_RESPONSE
from ..database import Database
from src.shared.proxy import relay
from ..database.lookup import resolve_session


@dataclass(frozen=True)
class LLMConfig:
    base_url: str
    api_key: str | None


def create_router(database: Database, config: LLMConfig):
    router = APIRouter(prefix="/internal/llm/v1", tags=["llm"])

    @router.post(
        "/chat/completions",
        response_class=StreamingResponse,
        responses=PROXY_RESPONSE,
        operation_id="proxy_llm",
    )
    def completions(
        body: dict[str, Any],
        session_id: Annotated[str, Header(alias="X-HaaS-Session-ID")],
        agent: Annotated[str, Header(alias="X-HaaS-Agent", min_length=1)],
    ):
        # Validate callback identity before contacting the provider.
        _, session = resolve_session(database, session_id)
        models = {"main": session.model, "small": session.small_model}
        requested_model = body.get("model")
        if not isinstance(requested_model, str) or requested_model not in models:
            raise HTTPException(400, "Model must be main or small")
        provider_body = {**body, "model": models[requested_model]}

        headers = {"X-HaaS-Session-ID": session_id, "X-HaaS-Agent": agent}
        if config.api_key is not None:
            headers["Authorization"] = f"Bearer {config.api_key}"

        try:
            response = requests.post(
                f"{config.base_url.rstrip('/')}/chat/completions",
                json=provider_body,
                headers=headers,
                stream=True,
                timeout=(5, 120),
            )
        except requests.RequestException as error:
            raise HTTPException(502, "LLM provider request failed") from error

        return relay(response)

    return router
