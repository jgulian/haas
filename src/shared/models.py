"""Request and response shapes for the API skeleton."""

from typing import Any
from pydantic import BaseModel, Field


class WorkspaceCreate(BaseModel):
    repository_url: str | None = Field(
        default=None,
        min_length=1,
        description="Optional Git remote URL (HTTPS, ssh://, or git@host:owner/repo.git), forwarded unchanged",
    )


class SessionCreate(BaseModel):
    repository_url: str | None = Field(
        default=None,
        min_length=1,
        description="Optional Git remote URL (HTTPS, ssh://, or git@host:owner/repo.git), forwarded unchanged",
    )
    model: str = Field(min_length=1)
    small_model: str | None = Field(
        default=None, min_length=1, description="Auxiliary model; defaults to model"
    )


class SessionCreated(BaseModel):
    session_id: str


class Message(BaseModel):
    message: str


class ToolData(BaseModel):
    # The harness and executor will define the contents, not HaaS.
    tool_data: dict[str, Any]


class NotImplementedResponse(BaseModel):
    detail: str


class WorkspaceMetadata(BaseModel):
    directory: str
    worktree: str
    is_git_repo: bool
    platform: str
    date: str


class MetadataRequest(BaseModel):
    session_id: str
    metadata: WorkspaceMetadata


class ToolCall(BaseModel):
    session_id: str
    message_id: str
    call_id: str
    tool: str
    args: dict[str, Any]
