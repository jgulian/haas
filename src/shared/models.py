"""Request and response shapes for the API skeleton."""

from typing import Annotated, Any, Literal
from pydantic import BaseModel, ConfigDict, Field, HttpUrl


class BwrapOptions(BaseModel):
    model_config = ConfigDict(extra="forbid")
    type: Literal["bwrap"] = "bwrap"


class MockOptions(BaseModel):
    model_config = ConfigDict(extra="forbid")
    type: Literal["mock"] = "mock"
    address: HttpUrl


class DockerOptions(BaseModel):
    model_config = ConfigDict(extra="forbid")
    type: Literal["docker"] = "docker"
    image_hash: str = Field(min_length=1)


ExecutorOptions = Annotated[
    BwrapOptions | MockOptions | DockerOptions, Field(discriminator="type")
]


class WorkspaceCreate(BaseModel):
    executor: ExecutorOptions = Field(default_factory=BwrapOptions)
    repository_url: str | None = Field(
        default=None,
        min_length=1,
        description="Optional Git remote URL (HTTPS, ssh://, or git@host:owner/repo.git), forwarded unchanged",
    )


class SessionCreate(BaseModel):
    executor: ExecutorOptions = Field(default_factory=BwrapOptions)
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


class LocalToolOrigin(BaseModel):
    type: Literal["local"] = "local"


class MCPToolOrigin(BaseModel):
    type: Literal["mcp"] = "mcp"
    server: str = Field(min_length=1)
    tool: str = Field(min_length=1)


class MCPResourceOrigin(BaseModel):
    type: Literal["mcp_resource"] = "mcp_resource"
    operation: Literal["resources/list", "resources/templates/list", "resources/read"]
    server: str | None = None


ToolOrigin = Annotated[
    LocalToolOrigin | MCPToolOrigin | MCPResourceOrigin, Field(discriminator="type")
]


class ToolCall(BaseModel):
    session_id: str
    message_id: str
    call_id: str
    origin: ToolOrigin
    tool: str
    args: dict[str, Any]


class SessionEvent(BaseModel):
    id: int = Field(ge=1)
    type: str
    session_id: str
    data: dict[str, Any]
