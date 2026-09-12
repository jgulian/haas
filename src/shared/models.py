"""Request and response shapes for the API skeleton."""

from typing import Any
from pydantic import BaseModel


class WorkspaceCreated(BaseModel):
    session_id: str


class Message(BaseModel):
    message: str


class LLMMessages(BaseModel):
    # Provider-specific message fields stay opaque to HaaS.
    messages: list[dict[str, Any]]


class ToolData(BaseModel):
    # The harness and executor will define the contents, not HaaS.
    tool_data: dict[str, Any]


class NotImplementedResponse(BaseModel):
    detail: str
