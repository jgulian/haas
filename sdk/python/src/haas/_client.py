"""The HTTP client: `Haas`, the `Workspace` and `Thread` handles it returns, and the long polls
that follow a thread's log. Imports the other private modules; the package re-exports its public
names. Start at `Haas`.
"""

import asyncio
import io
import os
import subprocess
import tarfile
import tempfile
import uuid
from collections.abc import AsyncGenerator, Iterable, Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, Self, overload

import httpx
from pydantic import ValidationError

from ._api import (
    Clock,
    Consistency,
    CreateThread,
    Interrupt,
    NetworkConfig,
    ReadFile,
    Recipe,
    ResourcesConfig,
    SendMessage,
    Snapshot,
    ThreadCreated,
    Uploaded,
    VmUsage,
    WorkspaceConfig,
    WorkspaceCreated,
    WriteFile,
    Written,
)
from ._models import (
    Conflict,
    Git,
    HaasError,
    InvalidRequest,
    LogPage,
    LogRow,
    Model,
    NotFound,
    ThreadBusy,
    TurnFailed,
    TurnResult,
)
from ._responder import Responder
from ._retry import Retryable, retry
from ._state import State
from ._tunnel import Target, Tunnel
from .events import Content, Failed, TurnFinished, TurnStarted

if TYPE_CHECKING:
    from ._tools import Tool


class Haas:
    """An asyncio client for the HaaS API. Use it as an async context manager.

    `base_url` defaults to the `HAAS_URL` environment variable. Waiting on a thread, as `run`,
    `follow` and a workspace's file calls do, re-reads its log every `poll_interval` seconds.

    With `state`, a local file records the IDs behind idempotency keys, log cursors and
    answers not yet accepted, so a restarted program picks up where it left off. While the API
    is unreachable or failing, every call retries with backoff, forever or until
    `give_up_after` seconds of failure, and then raises ApiUnavailable.

    A rerun of this, after a restart in the middle of the turn, reuses the workspace and thread
    its keys name, answers the thread's model calls again, and waits on the turn the first run
    started instead of sending the message twice:

    ```python
    async with haas.Haas(state="nightly.state") as client:
        workspace = await client.create_workspace(
            "./my-repo", idempotency_key="nightly-2026-10-02"
        )
        thread = await workspace.create_thread(model=MODEL.name, idempotency_key="upgrade")
        async with client.responder([workspace], model=MODEL):
            result = await thread.run(
                "Upgrade every dependency and fix what breaks.",
                idempotency_key="upgrade-request",
            )
    ```
    """

    def __init__(
        self,
        base_url: str | None = None,
        *,
        state: str | Path | None = None,
        give_up_after: float | None = None,
        poll_interval: float = 1.0,
    ) -> None:
        base_url = base_url or os.environ.get("HAAS_URL")
        if not base_url:
            raise HaasError("Pass base_url or set HAAS_URL to the HaaS API's URL")
        self.base_url = base_url.rstrip("/")
        self._give_up_after = give_up_after
        self._poll_interval = poll_interval
        self._state = State(state, self.base_url) if state is not None else None
        self._http = httpx.AsyncClient(
            base_url=self.base_url,
            timeout=httpx.Timeout(60),
        )

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self.close()

    async def close(self) -> None:
        await self._http.aclose()
        if self._state is not None:
            self._state.close()

    async def create_workspace(
        self,
        source: str | Path | Git | None = None,
        *,
        setup: str | None = None,
        idempotency_key: str | None = None,
        consistency: Consistency | None = None,
        network: NetworkConfig | None = None,
        resources: ResourcesConfig | None = None,
        image: Recipe | None = None,
    ) -> "Workspace":
        """Asks for a workspace holding `source`, uploaded from this machine: a local directory,
        everything in it included; a gzip tarball of one; or a `Git` repository. Without one the
        workspace starts empty. `setup` is a shell script run once as root in the workspace
        directory, after `source` is in place and before any thread runs; a failing script
        leaves the workspace being built again until it succeeds. `network` limits which names
        the workspace's guest may connect to; without it, the guest may connect anywhere. Lists
        such as `haas.PYTHON_NETWORK_ALLOW` hold the domains a package ecosystem installs from.
        `resources` sizes the workspace's VM; without it, the VM gets the service's default size.
        `image` is what the workspace's VM boots, such as `Recipe(base="ubuntu-26.04")`, with
        any packages and script it adds built once into an image every workspace with the same
        recipe shares; without it, the deployment's default image.

        A workspace whose every turn finds Java and uv installed, that reaches only GitHub's
        API and the Python and Alpine package indexes, on a VM with 4 CPUs and 8 GiB:

        ```python
        workspace = await client.create_workspace(
            "./my-repo",
            setup="apk add --no-cache python3 py3-pip openjdk21 uv",
            network=haas.NetworkConfig(
                allow=["api.github.com", *haas.PYTHON_NETWORK_ALLOW, *haas.ALPINE_NETWORK_ALLOW]
            ),
            resources=haas.ResourcesConfig(cpus=4, memory_mib=8192),
        )
        ```

        Errors:
        - HaasError: the API refused, or cloning the repository failed.
        - FileNotFoundError: `source` doesn't exist, or a `Git` source needs `git` installed.
        """
        saved = self._saved("workspaces", idempotency_key)
        if saved is not None:
            return Workspace(self, saved)

        config = WorkspaceConfig(
            consistency=consistency,
            idempotency_key=idempotency_key or new_key(),
            setup=setup,
            network=network,
            resources=resources,
            image=image,
        )
        files: list[tuple[str, Any]] = [
            (
                "config",
                (None, config.model_dump_json(exclude_none=True), "application/json"),
            )
        ]
        if source is not None:
            archive = await _archive(source)
            files.append(("archive", ("source.tar.gz", archive, "application/gzip")))
        body = await self._request("POST", "/workspaces", files=files)
        created = WorkspaceCreated.model_validate(body)
        self._save("workspaces", idempotency_key, created.workspace_id)
        return Workspace(self, created.workspace_id)

    async def query(
        self,
        prompt: str,
        *,
        source: str | Path | Git,
        model: Model,
        harness: str = "codex",
        system_prompt: str | None = None,
        tools: Iterable["Tool"] = (),
    ) -> TurnResult:
        """Runs `prompt` as one turn on a new workspace holding `source`, as `create_workspace`
        takes it, and deletes the workspace afterwards. This client answers the
        thread's model calls with `model` and its client tool calls with `tools` meanwhile.

        Errors:
        - TurnFailed: the turn failed.
        - ThreadBusy, HaasError, FileNotFoundError: as `create_workspace`, `create_thread` and
          `Thread.run` raise.
        """
        tools = list(tools)
        workspace = await self.create_workspace(source)
        try:
            thread = await workspace.create_thread(
                model=model.name,
                harness=harness,
                system_prompt=system_prompt,
                tools=tools,
            )
            async with self.responder([workspace], model=model, tools=tools):
                return await thread.run(prompt)
        finally:
            await workspace.delete()

    def workspace(
        self, workspace_id: int, *, thread_id: int | None = None
    ) -> "Workspace":
        """A handle to an existing workspace, bound to `thread_id` when given. It doesn't call
        the API, so a missing workspace shows only when the handle is used."""
        return Workspace(self, workspace_id, thread_id=thread_id)

    def thread(self, thread_id: int) -> "Thread":
        """A handle to an existing thread. It doesn't call the API, so a missing thread shows
        only when the handle is used."""
        return Thread(self, thread_id)

    def responder(
        self,
        workspaces: Iterable["Workspace | int"],
        *,
        model: Model | None = None,
        tools: Iterable["Tool"] = (),
    ) -> Responder:
        """Answer the model and client-tool requests of every thread on the workspaces."""
        return Responder(
            self,
            [w.id if isinstance(w, Workspace) else w for w in workspaces],
            model=model,
            tools=tools,
        )

    def _saved(self, kind: str, name: str | None) -> int | None:
        if self._state is None or name is None:
            return None
        return self._state.key(kind, name)

    def _save(self, kind: str, name: str | None, id: int) -> None:
        if self._state is not None and name is not None:
            self._state.set_key(kind, name, id)

    async def _request(self, method: str, path: str, **kwargs: Any) -> Any:
        return await retry(
            self._give_up_after, lambda: self._attempt(method, path, **kwargs)
        )

    async def _attempt(self, method: str, path: str, **kwargs: Any) -> Any:
        """One request. Raises Retryable when the API is unreachable or fails with a 5xx."""
        try:
            response = await self._http.request(method, path, **kwargs)
        except httpx.TransportError as error:
            raise Retryable(f"{method} {path}: {error!r}") from error
        self._check(method, path, response)
        return response.json() if response.content else None

    async def _download(self, key: str, save_to: Path | None) -> bytes | None:
        """Streams the file-store object `key` from `GET /{key}`, into `save_to` or memory,
        retrying from the start whenever the API can't be reached."""

        async def attempt() -> bytes | None:
            path = f"/{key}"
            try:
                async with self._http.stream("GET", path) as response:
                    if not response.is_success:
                        await response.aread()
                    self._check("GET", path, response)
                    if save_to is None:
                        return await response.aread()
                    file = await asyncio.to_thread(save_to.open, "wb")
                    try:
                        async for chunk in response.aiter_bytes():
                            await asyncio.to_thread(file.write, chunk)
                    finally:
                        await asyncio.to_thread(file.close)
                    return None
            except httpx.TransportError as error:
                raise Retryable(f"GET {path}: {error!r}") from error

        return await retry(self._give_up_after, attempt)

    def _check(self, method: str, path: str, response: httpx.Response) -> None:
        """Raises the error a failed response means: Retryable for a 5xx."""
        if response.status_code >= 500:
            raise Retryable(f"{method} {path}: {response.status_code}")
        if response.is_success:
            return

        try:
            message = response.json()["error"]
        except (ValueError, KeyError, TypeError):
            message = response.text
        error = {400: InvalidRequest, 404: NotFound, 409: Conflict}.get(
            response.status_code, HaasError
        )
        raise error(f"{method} {path}: {response.status_code} {message}")


async def _archive(source: str | Path | Git) -> bytes:
    """The gzip tarball `create_workspace` uploads for `source`."""
    if isinstance(source, Git):
        with tempfile.TemporaryDirectory() as directory:
            await asyncio.to_thread(_clone, source, Path(directory))
            skip = () if source.include_git else (".git",)
            return await asyncio.to_thread(_pack, Path(directory), skip)
    path = Path(source)
    if path.is_dir():
        return await asyncio.to_thread(_pack, path)
    return await asyncio.to_thread(path.read_bytes)


def _clone(repository: Git, directory: Path) -> None:
    """Clones `repository` into the empty `directory` and checks out its `ref`."""
    _git("clone", "--quiet", str(repository.repository), str(directory))
    if repository.ref is not None:
        _git("-C", str(directory), "checkout", "--quiet", repository.ref)


def _git(*arguments: str) -> None:
    done = subprocess.run(
        ["git", *arguments], capture_output=True, text=True, check=False
    )
    if done.returncode != 0:
        raise HaasError(f"git {arguments[0]} failed: {done.stderr.strip()}")


def _pack(directory: Path, skip: tuple[str, ...] = ()) -> bytes:
    """A gzip tarball of everything in `directory` but its top-level entries named in `skip`,
    named relative to it."""
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as tarball:
        for child in sorted(directory.iterdir()):
            if child.name not in skip:
                tarball.add(child, arcname=child.name)
    return buffer.getvalue()


def _path(save_to: str | Path | None) -> Path | None:
    return None if save_to is None else Path(save_to)


def new_key() -> str:
    """A key for a call the program didn't name, so retrying it can't repeat it."""
    return uuid.uuid4().hex


class Workspace:
    """A workspace. A workspace reached through a thread, such as `Thread.workspace` or a tool's
    `ctx.workspace`, is bound to that thread, and its file operations are queued in the
    thread's log, so they run in order with the thread's own work, are checkpointed as its
    consistency asks, and are rolled back with it.

    Tools move files between this program and the workspace while the agent works, so the
    model only names a path and the bytes skip its tokens:

    ```python
    @haas.tool
    async def get_template(ctx: haas.ToolContext, path: str) -> str:
        "Put the report template at a path relative to the working directory."
        await ctx.workspace.write(path, Path("report_template.md").read_bytes())
        return f"Wrote the template to {path}."


    @haas.tool
    async def deliver(ctx: haas.ToolContext, path: str) -> str:
        "Hand the user a finished file. The path is relative to the working directory."
        await ctx.workspace.read(path, save_to=Path("deliveries") / Path(path).name)
        return f"Delivered {path}."


    result = await client.query(
        "Get the report template, fill it in for this project as report.md, then deliver it.",
        source=".",
        model=MODEL,
        tools=[get_template, deliver],
    )
    ```
    """

    def __init__(
        self, client: Haas, workspace_id: int, *, thread_id: int | None = None
    ) -> None:
        self._client = client
        self.id = workspace_id
        self._thread_id = thread_id

    @overload
    async def read(self, path: str, *, save_to: None = None) -> bytes: ...

    @overload
    async def read(self, path: str, *, save_to: str | Path) -> None: ...

    async def read(
        self, path: str, *, save_to: str | Path | None = None
    ) -> bytes | None:
        """One file of the workspace, relative to its working directory: its bytes, or with
        `save_to` streamed to that local file instead.

        Errors:
        - HaasError: the workspace isn't bound to a thread, the file can't be read, or a
          rollback undid the request.
        - Conflict: the thread's harness is running a step and isn't waiting on a tool call.
        """
        answer = await self._ask(ReadFile(tool="read_file", path=path))
        return await self._client._download(answer["file"]["key"], _path(save_to))

    async def write(self, path: str, data: bytes) -> None:
        """Writes `data` to a file of the workspace, relative to its working directory,
        creating its directories and replacing any file there.

        Errors:
        - HaasError: the workspace isn't bound to a thread, the file can't be written, or a
          rollback undid the request.
        - Conflict: the thread's harness is running a step and isn't waiting on a tool call.
        """
        body = await self._client._request("POST", "/files", content=data)
        uploaded = Uploaded.model_validate(body)
        await self._ask(WriteFile(tool="write_file", path=path, key=uploaded.key))

    @overload
    async def snapshot(
        self,
        *,
        include: Iterable[str] = (),
        exclude: Iterable[str] = (),
        save_to: None = None,
    ) -> bytes: ...

    @overload
    async def snapshot(
        self,
        *,
        include: Iterable[str] = (),
        exclude: Iterable[str] = (),
        save_to: str | Path,
    ) -> None: ...

    async def snapshot(
        self,
        *,
        include: Iterable[str] = (),
        exclude: Iterable[str] = (),
        save_to: str | Path | None = None,
    ) -> bytes | None:
        """A gzip tarball of the working directory's files that an `include` glob selects, or
        all of them without any, and no `exclude` glob does: its bytes, or with `save_to`
        streamed to that local file instead. Globs follow `.gitignore`: `*` stays within a path
        segment, `**` crosses them, a leading slash anchors at the working directory, a trailing
        slash matches only directories, and a matched directory covers everything inside it.

        Snapshotting what a turn produced, once it's over:

        ```python
        workspace = await client.create_workspace("my-repo.tar.gz")
        thread = await workspace.create_thread(model=MODEL.name, harness="codex")
        async with client.responder([workspace], model=MODEL):
            await thread.run("Upgrade the project to Python 3.13 and fix what breaks.")
        await thread.workspace.snapshot(
            exclude=[".venv/", "__pycache__/", "*.log"], save_to="my-repo-upgraded.tar.gz"
        )
        ```

        Errors:
        - HaasError: the workspace isn't bound to a thread, or a rollback undid the request.
        - Conflict: the thread's harness is running a step and isn't waiting on a tool call.
        """
        answer = await self._ask(
            Snapshot(tool="snapshot", include=list(include), exclude=list(exclude))
        )
        return await self._client._download(answer["file"]["key"], _path(save_to))

    async def clock(self) -> datetime:
        """The workspace's clock, in UTC: the time the thread's harness gives the model, which
        can differ from this machine's. Dates the agent writes, such as "today" in a changelog,
        follow it, so a tool stamps its records on the same timeline by reading it:

        ```python
        @haas.tool
        async def log_progress(ctx: haas.ToolContext, note: str) -> str:
            "Record a step of progress for the user, in one line."
            PROGRESS.append(f"{await ctx.workspace.clock():%Y-%m-%d %H:%M:%S} {note}")
            return "Logged."
        ```

        Errors:
        - HaasError: the workspace isn't bound to a thread, the clock can't be read, or a
          rollback undid the request.
        - Conflict: the thread's harness is running a step and isn't waiting on a tool call.
        """
        answer = await self._ask(Clock(tool="clock"))
        return datetime.fromtimestamp(answer["clock"] / 1000, tz=UTC)

    async def _ask(self, tool: ReadFile | WriteFile | Snapshot | Clock) -> Any:
        """Queues `tool` in the bound thread's log, waits for the workspace's answer, and
        returns it."""
        if self._thread_id is None:
            raise HaasError(
                f"Workspace {self.id} isn't bound to a thread; use thread.workspace or a "
                "tool's ctx.workspace"
            )
        thread = Thread(self._client, self._thread_id, workspace_id=self.id)
        body = await self._client._request(
            "POST",
            f"/threads/{thread.id}/workspace",
            json=tool.model_dump(exclude_none=True),
        )
        request = Written.model_validate(body).event_id
        after = request
        while True:
            page = await thread._next(after)
            for row in page.rows:
                rolled_back = row.rolled_back
                if rolled_back is not None and request in rolled_back:
                    raise HaasError(f"A rollback undid workspace request {request}")
                if row.responds_to == request:
                    answer = row.data["result"]
                    if isinstance(answer, dict) and "error" in answer:
                        raise HaasError(f"{tool.tool} failed: {answer['error']}")
                    if isinstance(answer, dict) and "file_error" in answer:
                        raise HaasError(f"{tool.tool} failed: {answer['file_error']}")
                    return answer
            after = page.next

    async def create_thread(
        self,
        *,
        model: str,
        harness: str = "codex",
        system_prompt: str | None = None,
        tools: Iterable["Tool"] = (),
        harness_options: Mapping[str, str] | None = None,
        model_calls: Literal["client", "harness"] = "client",
        harness_endpoint: Literal["standard", "proprietary"] = "standard",
        idempotency_key: str | None = None,
    ) -> "Thread":
        """A new thread on this workspace. `harness_options` holds the harness's settings for it:
        its agent profile as `agent`, its `reasoning_effort` and the `name` its parent shows. With
        `model_calls="harness"`, the harness makes the thread's model calls itself, so its turns
        go on without a connected responder, and `harness_endpoint` says where it sends them: a
        `"standard"` Responses API endpoint through HaaS, or its own `"proprietary"` vendor
        endpoint, such as Codex with a ChatGPT login, which HaaS never sees. A workspace with
        `model` but not `workspace` consistency refuses a proprietary thread.

        A Hermes thread that plans and a Codex thread that builds, on one workspace:

        ```python
        planner = await workspace.create_thread(model=MODEL.name, harness="hermes")
        builder = await workspace.create_thread(
            model=MODEL.name,
            harness="codex",
            harness_options={"reasoning_effort": "high", "name": "builder"},
        )
        async with client.responder([workspace], model=MODEL):
            plan = await planner.run("How would you add retries with backoff to `Session.send`?")
            done = await builder.run(f"Implement this plan, then run the tests:\\n{plan.text}")
        ```
        """
        client = self._client
        saved_as = None if idempotency_key is None else f"{self.id}/{idempotency_key}"
        saved = client._saved("threads", saved_as)
        if saved is not None:
            return Thread(client, saved, workspace_id=self.id)

        # Validated rather than constructed, so the API's harness names are written only there.
        try:
            request = CreateThread.model_validate(
                {
                    "workspace_id": self.id,
                    "harness": harness,
                    "system_prompt": system_prompt,
                    "tools": [
                        {
                            "name": tool.name,
                            "description": tool.description,
                            "parameters": tool.parameters,
                        }
                        for tool in tools
                    ],
                    "metadata": {
                        **(harness_options or {}),
                        "model": model,
                        "model_calls": (
                            {"harness": {"endpoint": harness_endpoint}}
                            if model_calls == "harness"
                            else model_calls
                        ),
                    },
                    "idempotency_key": idempotency_key or new_key(),
                }
            )
        except ValidationError as error:
            raise InvalidRequest(f"POST /threads: {error}") from error
        body = await client._request(
            "POST", "/threads", json=request.model_dump(exclude_none=True)
        )
        created = ThreadCreated.model_validate(body)
        client._save("threads", saved_as, created.thread_id)
        return Thread(client, created.thread_id, workspace_id=self.id)

    def tunnel(
        self,
        *,
        routes: Mapping[str, Target] | None = None,
        forwards: Mapping[int, int] | None = None,
    ) -> Tunnel:
        """Hold the workspace's tunnel: answer the connections its guest opens to the routes
        it was created with, through `routes`, and carry each connection to a local port in
        `forwards` to the guest's port it maps to. See `Tunnel`."""
        return Tunnel(self, routes=routes or {}, forwards=forwards or {})

    async def vm_usage(self) -> VmUsage:
        """What the workspace's VM has used on the host, as of its newest answer or save; zero
        before the VM first runs. It covers every thread on the workspace and everything the
        guest did, idle time included, where `Thread.command_time` counts one thread's commands.
        Both survive the workspace hibernating, neither counts time it spent saved, and a
        rollback rewinds both:

        ```python
        async with client.responder([workspace], model=MODEL):
            await thread.run("Run the test suite and fix the first failing test.")
        usage = await workspace.vm_usage()
        print(f"Commands ran for {await thread.command_time() / 1000:.1f} s")
        print(f"The VM used {usage.cpu_ms / 1000:.1f} s of host CPU")
        print(f"Its memory peaked at {usage.memory_peak_bytes / 2**20:.0f} MiB")
        ```
        """
        body = await self._client._request("GET", f"/workspaces/{self.id}/usage")
        return VmUsage.model_validate(body)

    async def delete(self) -> None:
        """Mark the workspace and its threads dead. Deleting again succeeds."""
        await self._client._request("DELETE", f"/workspaces/{self.id}")


class Thread:
    """A thread: one harness session on a workspace, whose log records everything it does.
    `Workspace.create_thread` makes one, and `Haas.thread` reaches an existing one by ID.

    A conversation over several turns, each finding every file the turns before it wrote:

    ```python
    workspace = await client.create_workspace(
        haas.Git("https://github.com/psf/requests", ref="main")
    )
    thread = await workspace.create_thread(
        model=MODEL.name, system_prompt="You maintain this repository. Keep changes small."
    )
    async with client.responder([workspace], model=MODEL):
        plan = await thread.run("Read the README and list three quick improvements.")
        done = await thread.run("Do the first one, then run the tests.")
    ```
    """

    def __init__(
        self, client: Haas, thread_id: int, *, workspace_id: int | None = None
    ) -> None:
        self._client = client
        self.id = thread_id
        self._workspace_id = workspace_id

    @property
    def workspace(self) -> Workspace:
        """The thread's workspace, bound to the thread. Only a thread from
        `Workspace.create_thread` knows its workspace.

        Errors:
        - HaasError: the thread was made with `Haas.thread`, which doesn't know it.
        """
        if self._workspace_id is None:
            raise HaasError(
                f"Thread {self.id} doesn't know its workspace; get it from create_thread"
            )
        return Workspace(self._client, self._workspace_id, thread_id=self.id)

    async def send(self, text: str, *, idempotency_key: str | None = None) -> int:
        """Send a user message once, however often it's retried; returns its event ID."""
        return await self._append(text, idempotency_key)

    async def interrupt(self, *, idempotency_key: str | None = None) -> int:
        """Interrupt the current turn; returns the interrupt's event ID."""
        return await self._append(None, idempotency_key)

    async def run(self, text: str, *, idempotency_key: str | None = None) -> TurnResult:
        """Send a user message to an idle thread and wait for the turn it starts to finish.

        With `idempotency_key`, a rerun after a restart finds the message the first run sent and
        waits on its turn instead of sending it again. A rollback that deletes the message
        sends it again, once no turn is running.

        Errors:
        - ThreadBusy: a turn was already running, so nothing was sent.
        - TurnFailed: the harness reported the turn failed; the message stays in the log.

        Steps:
        1. Read the whole log to find the message or, without it, to check no turn is open,
           then send the message.
        2. Follow the log from the message to the next `TurnFinished`, keeping the model's
           text and dropping what rollbacks delete.
        """
        key = idempotency_key or new_key()
        message = await self._start(text, key, wait=False)
        texts: dict[int, str] = {}
        after = message
        while True:
            page = await self._next(after)
            for row in page.rows:
                after = row.event_id
                rolled_back = row.rolled_back
                if rolled_back is not None:
                    texts = {
                        i: said for i, said in texts.items() if i not in rolled_back
                    }
                    if message in rolled_back:
                        message = after = await self._start(text, key, wait=True)
                        break
                    continue
                event = row.event
                if isinstance(event, Content) and event.kind == "text":
                    texts[row.event_id] = event.text
                if isinstance(event, TurnFinished):
                    outcome = event.outcome
                    if isinstance(outcome, Failed):
                        raise TurnFailed(outcome.message)
                    answer = next(reversed(texts.values()), None)
                    return TurnResult(text=answer, outcome=outcome)

    async def _start(self, text: str, key: str, *, wait: bool) -> int:
        """Returns the event ID of the user message carrying `key`, sending it first when the
        log has none. It sends only while no turn is running: with `wait` it waits for the
        running turn to finish, and without it raises ThreadBusy."""
        client = self._client
        while True:
            open_turn, found, end = await retry(
                client._give_up_after, lambda: self._scan("user_message", key)
            )
            if found is not None:
                return found
            if not open_turn:
                return await self._post(text, key, search=False)
            if not wait:
                raise ThreadBusy(f"Thread {self.id} is in the middle of a turn")
            await self._turn_end(end)

    async def _turn_end(self, after: int) -> None:
        """Waits for a `TurnFinished` or a rollback after `after`."""
        while True:
            page = await self._next(after)
            for row in page.rows:
                if row.rolled_back is not None or isinstance(row.event, TurnFinished):
                    return
            after = page.next

    async def _append(self, text: str | None, idempotency_key: str | None) -> int:
        """Posts a user message with `text`, or an interrupt without, unless the state file
        saved its key's event ID."""
        client = self._client
        kind = "interrupts" if text is None else "messages"
        name = None if idempotency_key is None else f"{self.id}/{idempotency_key}"
        saved = client._saved(kind, name)
        if saved is not None:
            return saved

        # A key the program chose may have been sent by an earlier run that died.
        event_id = await self._post(
            text, idempotency_key or new_key(), search=idempotency_key is not None
        )
        client._save(kind, name, event_id)
        return event_id

    async def _post(self, text: str | None, key: str, *, search: bool) -> int:
        """Posts a user message with `text`, or an interrupt without, carrying `key`. The
        server doesn't deduplicate them, so before repeating one whose first attempt may have
        landed, it looks for the key in the log; `search` looks before the first attempt too."""
        client = self._client
        if text is None:
            kind, path = "interrupt", "interrupt"
            request: SendMessage | Interrupt = Interrupt(idempotency_key=key)
        else:
            kind, path = "user_message", "messages"
            request = SendMessage(text=text, idempotency_key=key)

        async def attempt() -> int:
            nonlocal search
            if search:
                _, found, _ = await self._scan(kind, key)
                if found is not None:
                    return found
            search = True
            body = await client._attempt(
                "POST", f"/threads/{self.id}/{path}", json=request.model_dump()
            )
            return Written.model_validate(body).event_id

        return await retry(client._give_up_after, attempt)

    async def _scan(self, kind: str, key: str) -> tuple[bool, int | None, int]:
        """Reads the whole log once. Returns whether a turn is open at its end, the event ID of
        the message or interrupt carrying `key` if the log has one, and the last event ID read.
        Raises Retryable when the API can't be reached."""
        after = 0
        open_turn = False
        found = None
        while True:
            body = await self._client._attempt(
                "GET", f"/threads/{self.id}/log", params={"after": after, "limit": 1000}
            )
            page = LogPage.model_validate(body)
            if not page.rows:
                return open_turn, found, after
            for row in page.rows:
                data = row.data
                if (
                    row.type == "response"
                    and isinstance(data, dict)
                    and data.get("type") == kind
                    and data.get("idempotency_key") == key
                ):
                    found = row.event_id
                event = row.event
                if isinstance(event, TurnStarted):
                    open_turn = True
                elif isinstance(event, TurnFinished):
                    open_turn = False
            after = page.next

    async def command_time(self) -> int:
        """How long the thread's commands have run in its workspace, in milliseconds: the
        `total_ms` of the newest workspace response that no rollback deleted, or 0 before any.
        It's measured inside the guest, from when each command started until it exited,
        counting commands that overlap once, so a command left running in the background counts
        the whole time it runs."""
        totals: dict[int, int] = {}
        after = 0
        while True:
            page = await self.read(after, limit=1000)
            if not page.rows:
                return totals[max(totals)] if totals else 0
            for row in page.rows:
                rolled_back = row.rolled_back
                if rolled_back is not None:
                    totals = {i: t for i, t in totals.items() if i not in rolled_back}
                command_time = row.command_time
                if command_time is not None:
                    totals[row.event_id] = command_time.total_ms
            after = page.next

    async def read(self, after: int = 0, limit: int = 100) -> LogPage:
        """Log rows after `after`, none when the log has nothing newer."""
        body = await self._client._request(
            "GET", f"/threads/{self.id}/log", params={"after": after, "limit": limit}
        )
        return LogPage.model_validate(body)

    async def _next(self, after: int) -> LogPage:
        """The log rows after `after`, re-reading every poll interval until there are some."""
        while True:
            page = await self.read(after, limit=1000)
            if page.rows:
                return page
            await asyncio.sleep(self._client._poll_interval)

    async def follow(
        self, after: int | None = None, *, replay: bool = False
    ) -> AsyncGenerator[LogRow, None]:
        """Yield log rows as they arrive, forever.

        By default it resumes after the last row the program consumed, as saved in the state
        file (or from the start without one); `replay` starts from the beginning and `after`
        after that event. A row counts as consumed once the program asks for the next one.
        A `rollback` row means the events in its `rolled_back` range were deleted: drop them.
        """
        state = self._client._state
        if after is None:
            after = 0 if replay or state is None else state.cursor(self.id)
        while True:
            page = await self._next(after)
            for row in page.rows:
                yield row
                after = row.event_id
                if state is not None:
                    state.set_cursor(self.id, after)

    async def delete(self) -> None:
        """Mark the thread dead. Deleting again succeeds."""
        await self._client._request("DELETE", f"/threads/{self.id}")
