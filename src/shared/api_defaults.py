"""Shared documentation defaults for the unimplemented API."""

from typing import Any

from fastapi import FastAPI
from .models import NotImplementedResponse

STREAM_RESPONSE: dict[int | str, dict[str, Any]] = {
    200: {
        "description": "Server-sent events; each data field contains JSON. Event payloads are not defined yet.",
        "content": {"text/event-stream": {"schema": {"type": "string"}}},
    }
}


PROXY_RESPONSE: dict[int | str, dict[str, Any]] = {
    200: {
        "description": "Upstream JSON response or server-sent event stream, forwarded unchanged.",
        "content": {
            "application/json": {"schema": {"type": "object"}},
            "text/event-stream": {"schema": {"type": "string"}},
        },
    }
}


def app(title: str) -> FastAPI:
    return FastAPI(
        title=title,
        version="0.1.0",
        description="API skeleton. Valid requests return 501 until functionality is implemented.",
        responses={
            501: {"model": NotImplementedResponse, "description": "Not implemented"}
        },
    )
