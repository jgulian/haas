"""The API's request and response bodies and the responder websocket's messages.

Generated from `tests/fixtures/openapi.json`, which pins the OpenAPI description derived in
`src/api/mod.rs`. Do not edit: run `uv run python scripts/sdk_types.py`.
"""

from __future__ import annotations

from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field
from typing_extensions import TypeAliasType


class Consistency(BaseModel):
    """
    Which kinds of results, once delivered to a harness, are never rolled back. It belongs to the
    workspace because only a workspace result is speculative until a checkpoint contains it;
    every other result is rolled back only because it followed one. Every thread on the workspace,
    subagents included, follows it.

    The workspace service enforces `workspace` by checkpointing every request. For `model` and
    `external_tool` requests, the harness manager puts a checkpoint request ahead of a request
    that would wait, and the request isn't pending until that checkpoint is answered.
    """

    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
    )
    external_tool: bool | None = False
    """
    A client tool request waits until every earlier workspace result in its thread
    is durable.
    """
    model: bool | None = False
    """
    A model request waits until every earlier workspace result in its thread is durable.
    Without `workspace`, it can't hold for a thread whose harness calls a `proprietary`
    endpoint, so such a thread is refused.
    """
    workspace: bool | None = False
    """
    A workspace result is delivered only once a checkpoint contains it, so nothing is ever
    rolled back and the other two hold as well.
    """


class ErrorBody(BaseModel):
    """
    The body of every failed request.
    """

    model_config = ConfigDict(
        frozen=True,
    )
    error: str
    """
    What went wrong, for a person to read.
    """


class Gpu(BaseModel):
    """
    GPUs of one kind passed through to the workspace's guest.
    """

    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
    )
    count: Annotated[int, Field(ge=1)]
    """
    How many.
    """
    kind: str
    """
    The GPU model, such as `nvidia-l4`.
    """


class Interrupt(BaseModel):
    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
    )
    idempotency_key: str | None = None
    """
    Stored with the interrupt so a client can find it in the log; the API doesn't
    deduplicate.
    """


class Harness(BaseModel):
    """
    The harness makes its own calls, through `endpoint`; no client needs to be connected.
    """

    model_config = ConfigDict(
        frozen=True,
    )
    endpoint: Literal["standard", "proprietary"]
    """
    Where a harness that makes its own model calls sends them.
    """


class ModelCaller1(BaseModel):
    """
    The harness makes its own calls, through `endpoint`; no client needs to be connected.
    """

    model_config = ConfigDict(
        frozen=True,
    )
    harness: Harness
    """
    The harness makes its own calls, through `endpoint`; no client needs to be connected.
    """


class NetworkConfig(BaseModel):
    """
    Which names the workspace's guest may open TCP connections to, read from the TLS server
    name or HTTP `Host` each connection carries, and which addresses its caller answers instead.
    Each name is a domain name, matched exactly. Whatever the names admit, a connection to the
    service's host or the networks around it (loopback, private, link-local and shared
    addresses, or a name that resolves to one) is refused; `routes` reach services there. A
    refused connection is reset. DNS is always answered. Fixed when the workspace is created.
    """

    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
    )
    allow: list[str] | None = None
    """
    When present, only these names are allowed, and connections without a name, such as
    those to a bare IP address or that hide their name with Encrypted Client Hello, are
    refused.
    """
    deny: list[str] | None = None
    """
    Names refused even when `allow` lists them.
    """
    routes: list[str] | None = None
    """
    Addresses, each an IP address and port such as `10.0.0.5:22`, whose connections go to
    the workspace's tunnel instead of the network, whatever `allow` and `deny` say. While no
    client holds the tunnel, they are reset.
    """


class OperationRequest(BaseModel):
    """
    One request in a protocol the harness defines, such as Codex's exec-server, for the guest
    program named `handler` to answer. The workspace passes `body` to it unread and answers with
    [`WorkspaceResult::Operation`] whenever the handler does, or with [`WorkspaceResult::Error`]
    when no such handler runs in the guest.
    """

    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
    )
    body: Any
    handler: str


class Recipe(BaseModel):
    """
    What an image is built from: a built-in base and, for a user-defined image, the packages and
    script it adds to the base. A recipe that adds nothing is the base image itself.
    """

    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
    )
    base: Literal["alpine-3.24", "ubuntu-26.04"]
    """
    The built-in image this one starts from.
    """
    packages: list[str] | None = None
    """
    Packages the base's package manager installs.
    """
    script: str | None = None
    """
    A shell script run once as root while the image is built, after `packages` are
    installed. Every workspace built from the image starts from what it leaves.
    """


class ResourcesConfig(BaseModel):
    """
    How large the workspace's VM is. Each size left out takes the service's default. A workspace
    waits until a workspace service host has room for it, so one larger than every host never
    starts. Fixed when the workspace is created.
    """

    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
    )
    cpus: Annotated[int | None, Field(ge=1)] = None
    """
    Virtual CPUs.
    """
    gpu: Gpu | None = None
    memory_mib: Annotated[int | None, Field(ge=1)] = None
    """
    Memory, in MiB.
    """


class SendMessage(BaseModel):
    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
    )
    idempotency_key: str | None = None
    """
    Stored with the message so a client can find it in the log; the API doesn't deduplicate.
    """
    text: str


class Subscribed(BaseModel):
    """
    A message to the client.
    """

    model_config = ConfigDict(
        frozen=True,
    )
    type: Literal["subscribed"]


class Error(BaseModel):
    """
    A message to the client.
    """

    model_config = ConfigDict(
        frozen=True,
    )
    message: str
    type: Literal["error"]


class ShellRequest(BaseModel):
    """
    Run a command in the workspace. Without `yield_time_ms` it runs to completion; with it, the
    call returns after that long with the output so far and, if the command still runs, a session
    ID for [`WriteStdinRequest`].
    """

    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
    )
    after_exit: Literal["kill_group", "kill_group_on_failure"]
    """
    What happens to the rest of a command's process group, such as `cmd &`, once the command
    itself exits. Each harness picks the rule its upstream follows; processes that left the group
    are never touched.
    """
    argv: list[str]
    """
    The program and its arguments. No shell is added; a harness names its own.
    """
    stdin: str | None = None
    """
    Written to the command's standard input, which is then closed.
    """
    timeout_ms: Annotated[int | None, Field(ge=0)] = None
    """
    Kill the command once this has passed: SIGTERM to its process group, then SIGKILL if it
    still runs 3 s later.
    """
    tty: bool | None = None
    """
    Run the command in a pseudo-terminal.
    """
    workdir: str
    """
    The absolute working directory inside the workspace.
    """
    yield_time_ms: Annotated[int | None, Field(ge=0)] = None


class ThreadMetadata(BaseModel):
    """
    What a thread was created with, beyond its harness, prompt and tools. Only the model is
    required; a subagent's child takes its spawn's values.
    """

    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
    )
    agent: str | None = None
    """
    The harness's agent profile for the thread, such as `explore`.
    """
    depth: Annotated[int | None, Field(ge=0)] = None
    """
    How many ancestors the thread has, 0 for a root. Only the harness manager sets it, for a
    child the harness started; the API rejects it.
    """
    model: str
    """
    The model that answers the thread's model requests.
    """
    model_calls: Literal["client"] | ModelCaller1 | None = None
    """
    Who makes the thread's model calls. A subagent's child takes its parent's.
    """
    name: str | None = None
    """
    The name the thread's parent shows for it.
    """
    reasoning_effort: str | None = None
    """
    The reasoning effort the thread's model calls ask for, such as `high`.
    """


class ToolDefinition(BaseModel):
    """
    A tool offered to a thread's model, stored in the thread's `available_tools`.
    """

    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
    )
    description: str
    name: str
    parameters: Any
    """
    JSON Schema the model is shown for the tool's arguments.
    """


class OpenedStream(BaseModel):
    """
    The guest connected from `source` to `destination`, one of the workspace's routes. Open
    `/workspaces/{id}/tunnel/streams/{stream}` promptly to carry the connection: the guest's
    connection is reset if its stream isn't opened soon.
    """

    model_config = ConfigDict(
        frozen=True,
    )
    destination: str
    source: str
    stream: Annotated[int, Field(ge=0)]
    type: Literal["stream"]


TunnelMessage = TypeAliasType("TunnelMessage", OpenedStream)
"""
A message on the tunnel's control websocket.
"""


class Uploaded(BaseModel):
    model_config = ConfigDict(
        frozen=True,
    )
    key: str
    """
    `files/<id>`, for `write_file`; `GET /files/{id}` reads it back.
    """


class VmUsage(BaseModel):
    """
    What a VM has used on the host, measured from outside the guest for the whole VM.
    """

    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
    )
    cpu_ms: Annotated[int, Field(ge=0)]
    """
    CPU time of the VM's process, its virtual CPUs included.
    """
    cpu_stall_ms: Annotated[int, Field(ge=0)]
    """
    How long some of the VM's work waited for a host CPU.
    """
    io_stall_ms: Annotated[int, Field(ge=0)]
    """
    How long some of the VM's work waited on host IO.
    """
    memory_peak_bytes: Annotated[int, Field(ge=0)]
    """
    The most resident memory the VM's process held at once.
    """
    memory_stall_ms: Annotated[int, Field(ge=0)]
    """
    How long some of the VM's work waited on host memory reclaim.
    """


class WorkspaceConfig(BaseModel):
    """
    The `config` part of a create request.
    """

    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
    )
    consistency: Consistency | None = None
    idempotency_key: str | None = None
    """
    A retry with the same key gets the workspace the first attempt created.
    """
    image: Recipe | None = None
    network: NetworkConfig | None = None
    resources: ResourcesConfig | None = None
    setup: str | None = None
    """
    A shell script run once as root in the workspace directory, after the archive is in
    place and before any thread runs. A failing script leaves the workspace being built again
    until it succeeds.
    """


class Metadata(BaseModel):
    """
    The workspace's [`WorkspaceMetadata`]. A harness asks once, before its first turn.
    """

    model_config = ConfigDict(
        frozen=True,
    )
    tool: Literal["metadata"]


class Clock(BaseModel):
    """
    The guest's clock: what time it is for the model. A harness asks before every turn, and
    whenever the model asks the time.
    """

    model_config = ConfigDict(
        frozen=True,
    )
    tool: Literal["clock"]


class Shell(ShellRequest):
    """
    What a [`WorkspaceRequest`] asks the workspace to do.
    """

    model_config = ConfigDict(
        frozen=True,
    )
    tool: Literal["shell"]


class Operation(OperationRequest):
    """
    What a [`WorkspaceRequest`] asks the workspace to do.
    """

    model_config = ConfigDict(
        frozen=True,
    )
    tool: Literal["operation"]


class ReadFile(BaseModel):
    """
    Copy one file, relative to the working directory, into the file store.
    """

    model_config = ConfigDict(
        frozen=True,
    )
    path: str
    tool: Literal["read_file"]


class WriteFile(BaseModel):
    """
    Copy the file-store object `key` to `path`, relative to the working directory, creating
    its directories and replacing any file there.
    """

    model_config = ConfigDict(
        frozen=True,
    )
    key: str
    path: str
    tool: Literal["write_file"]


class Snapshot(BaseModel):
    """
    Copy a gzip tarball of the working directory's files into the file store: those an
    `include` glob selects, or all of them without any, and no `exclude` glob does. Globs
    follow `.gitignore`, as `runner.py`'s `files` describes.
    """

    model_config = ConfigDict(
        frozen=True,
    )
    exclude: list[str] | None = None
    include: list[str] | None = None
    tool: Literal["snapshot"]


class Checkpoint(BaseModel):
    """
    Nothing but a checkpoint, which this request always takes whatever its `checkpoint` says.
    The harness manager sends it ahead of a request that waits for durability; harnesses
    never see it.
    """

    model_config = ConfigDict(
        frozen=True,
    )
    tool: Literal["checkpoint"]


class WorkspaceRequest1(BaseModel):
    """
    A request for the workspace: what to do, and whether its answer must be durable.
    """

    model_config = ConfigDict(
        frozen=True,
    )
    checkpoint: bool | None = None
    """
    Commit a save holding this request's effects, and every earlier request's, in the same
    transaction as its answer. An answer without one is speculative: if the workspace is
    restored from an earlier save, the answer and everything its thread did after it are
    rolled back, and the request runs again.
    """


class WorkspaceRequest2(Metadata, WorkspaceRequest1):
    """
    A request for the workspace: what to do, and whether its answer must be durable.
    """

    model_config = ConfigDict(
        frozen=True,
    )


class WorkspaceRequest3(Clock, WorkspaceRequest1):
    """
    A request for the workspace: what to do, and whether its answer must be durable.
    """

    model_config = ConfigDict(
        frozen=True,
    )


class WorkspaceRequest4(Shell, WorkspaceRequest1):
    """
    A request for the workspace: what to do, and whether its answer must be durable.
    """

    model_config = ConfigDict(
        frozen=True,
    )


class WorkspaceRequest6(Operation, WorkspaceRequest1):
    """
    A request for the workspace: what to do, and whether its answer must be durable.
    """

    model_config = ConfigDict(
        frozen=True,
    )


class WorkspaceRequest7(ReadFile, WorkspaceRequest1):
    """
    A request for the workspace: what to do, and whether its answer must be durable.
    """

    model_config = ConfigDict(
        frozen=True,
    )


class WorkspaceRequest8(WriteFile, WorkspaceRequest1):
    """
    A request for the workspace: what to do, and whether its answer must be durable.
    """

    model_config = ConfigDict(
        frozen=True,
    )


class WorkspaceRequest9(Snapshot, WorkspaceRequest1):
    """
    A request for the workspace: what to do, and whether its answer must be durable.
    """

    model_config = ConfigDict(
        frozen=True,
    )


class WorkspaceRequest10(Checkpoint, WorkspaceRequest1):
    """
    A request for the workspace: what to do, and whether its answer must be durable.
    """

    model_config = ConfigDict(
        frozen=True,
    )


class WriteStdinRequest(BaseModel):
    """
    Write to a running command's standard input, or poll it when `chars` is empty. It returns
    the output produced since the last call after `yield_time_ms`.
    """

    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
    )
    chars: str | None = None
    session_id: Annotated[int, Field(ge=0)]
    yield_time_ms: Annotated[int, Field(ge=0)]


class Written(BaseModel):
    """
    The log row a request wrote.
    """

    model_config = ConfigDict(
        frozen=True,
    )
    event_id: int
    """
    An event's position in its thread's log. IDs only increase, even across rollbacks.
    """


class Subscribe(BaseModel):
    """
    A message from the client. The first must subscribe, and only the first.
    """

    model_config = ConfigDict(
        frozen=True,
    )
    targets: list[Literal["model", "workspace", "client"]] | None = None
    type: Literal["subscribe"]
    workspaces: list[int]


class Answer(BaseModel):
    """
    A message from the client. The first must subscribe, and only the first.
    """

    model_config = ConfigDict(
        frozen=True,
    )
    data: Any
    request_id: int
    """
    An event's position in its thread's log. IDs only increase, even across rollbacks.
    """
    thread_id: int
    type: Literal["answer"]


ClientMessage = TypeAliasType("ClientMessage", Subscribe | Answer)
"""
A message from the client. The first must subscribe, and only the first.
"""


class CreateThread(BaseModel):
    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
    )
    harness: Literal["codex", "hermes"]
    idempotency_key: str | None = None
    """
    A retry with the same key gets the thread the first attempt created.
    """
    metadata: ThreadMetadata
    system_prompt: str | None = None
    tools: list[ToolDefinition]
    """
    The client tools the thread's model may call, which the client answers. Names must be
    non-empty and unique.
    """
    workspace_id: int


class CreateWorkspace(BaseModel):
    """
    The multipart body of a create request, whose parts must come in this order.
    """

    model_config = ConfigDict(
        frozen=True,
    )
    archive: bytes | None = None
    """
    A gzip tarball of the files the workspace starts with; without it, it starts empty.
    """
    config: WorkspaceConfig


class LogRow(BaseModel):
    model_config = ConfigDict(
        frozen=True,
    )
    data: Any
    event_id: int
    """
    An event's position in its thread's log. IDs only increase, even across rollbacks.
    """
    harness_time: int | None = None
    """
    When the harness did what a `log` row records, in Unix milliseconds on the harness's own
    clock, if the harness reported it.
    """
    responds_to: int | None = None
    target: Literal["model", "workspace", "client"] | None = None
    type: Literal["request", "response", "log", "rollback"]
    """
    The kind of a log row, from the harness's point of view.
    """


class Request(BaseModel):
    """
    A message to the client.
    """

    model_config = ConfigDict(
        frozen=True,
    )
    data: Any
    request_id: int
    """
    An event's position in its thread's log. IDs only increase, even across rollbacks.
    """
    target: Literal["model", "workspace", "client"]
    """
    Who answers a request.
    """
    thread_id: int
    type: Literal["request"]
    workspace_id: int


class Withdrawn(BaseModel):
    """
    A message to the client.
    """

    model_config = ConfigDict(
        frozen=True,
    )
    request_id: int
    """
    An event's position in its thread's log. IDs only increase, even across rollbacks.
    """
    thread_id: int
    type: Literal["withdrawn"]


class Accepted(BaseModel):
    """
    A message to the client.
    """

    model_config = ConfigDict(
        frozen=True,
    )
    request_id: int
    """
    An event's position in its thread's log. IDs only increase, even across rollbacks.
    """
    thread_id: int
    type: Literal["accepted"]


class Rejected(BaseModel):
    """
    A message to the client.
    """

    model_config = ConfigDict(
        frozen=True,
    )
    reason: Literal["not_pending", "thread_dead", "invalid"]
    """
    Why an answer wasn't written.
    """
    request_id: int
    """
    An event's position in its thread's log. IDs only increase, even across rollbacks.
    """
    thread_id: int
    type: Literal["rejected"]


ServerMessage = TypeAliasType(
    "ServerMessage", Subscribed | Error | Request | Withdrawn | Accepted | Rejected
)
"""
A message to the client.
"""


class ThreadCreated(BaseModel):
    model_config = ConfigDict(
        frozen=True,
    )
    thread_id: int


class WorkspaceCreated(BaseModel):
    model_config = ConfigDict(
        frozen=True,
    )
    workspace_id: int


class WriteStdin(WriteStdinRequest):
    """
    What a [`WorkspaceRequest`] asks the workspace to do.
    """

    model_config = ConfigDict(
        frozen=True,
    )
    tool: Literal["write_stdin"]


class WorkspaceRequest5(WriteStdin, WorkspaceRequest1):
    """
    A request for the workspace: what to do, and whether its answer must be durable.
    """

    model_config = ConfigDict(
        frozen=True,
    )


WorkspaceRequest = TypeAliasType(
    "WorkspaceRequest",
    WorkspaceRequest2
    | WorkspaceRequest3
    | WorkspaceRequest4
    | WorkspaceRequest5
    | WorkspaceRequest6
    | WorkspaceRequest7
    | WorkspaceRequest8
    | WorkspaceRequest9
    | WorkspaceRequest10,
)
"""
A request for the workspace: what to do, and whether its answer must be durable.
"""


WorkspaceTool = TypeAliasType(
    "WorkspaceTool",
    Metadata
    | Clock
    | Shell
    | WriteStdin
    | Operation
    | ReadFile
    | WriteFile
    | Snapshot
    | Checkpoint,
)
"""
What a [`WorkspaceRequest`] asks the workspace to do.
"""


class LogPage(BaseModel):
    model_config = ConfigDict(
        frozen=True,
    )
    next: int
    """
    The `after` that reads the rows following these.
    """
    rows: list[LogRow]
