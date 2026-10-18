"""Replays a package against a haas server. It recreates the run's workspace and root thread,
then answers every thread's model requests with its recorded responses, in order, while haas
and the workspace's VM run everything else for real. Start at `replay`."""

from __future__ import annotations

import asyncio
import json
import logging
import socket
import tempfile
import time
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from pathlib import Path
from typing import TYPE_CHECKING, Any

from pydantic import BaseModel, ConfigDict

from .._api import VmUsage
from .._models import ModelCall, ToolContext
from .._tools import Tool
from .._tunnel import Target
from ._package import (
    ClientAnswer,
    Command,
    ExternalService,
    GitService,
    Input,
    Manifest,
    ModelResponse,
    Package,
    Service,
    ThreadSpec,
)
from ._report import CommandDrift, Desync, Report, ThreadReport

if TYPE_CHECKING:
    from .._client import Haas, Workspace

logger = logging.getLogger("haas.replay")

# How long a response waits for every earlier command's response before it's sent anyway.
GATE_TIMEOUT_S = 60.0


async def replay(
    client: Haas,
    package: Package,
    *,
    routes: Mapping[str, Target],
    paced: bool,
    strict: bool,
    cut_s: float | None,
) -> Report:
    """Replays `package` on `client`'s server and reports how it went.

    `routes` answers the package's external services, by route. `paced` waits out each
    response's recorded generation time before sending it; without it, responses go as soon as
    their thread asks. `strict` ends the replay at its first desync instead of noting it and
    going on. `cut_s` replays only the responses the model began in the run's first `cut_s`
    seconds, none meaning all of them. Otherwise the replay ends once every thread has asked
    for a response past the cut. The workspace is deleted at the end.

    Errors:
    - ValueError: `routes` lacks one of the package's external services.
    - HaasError: haas refused a request.
    - RuntimeError: `git daemon` didn't start.

    Steps:
    1. Serve the package's Git remotes, and create the workspace as it was recorded.
    2. Create the root thread, hold the tunnel and answer the threads' requests, and send the
       root its first inputs.
    3. When the replay ends, read the threads' logs to compare each command with its recording.
    """
    manifest = package.manifest()
    unrouted = {
        route
        for route, service in manifest.services.items()
        if isinstance(service, ExternalService)
    } - set(routes)
    if unrouted:
        raise ValueError(f"No route given for {sorted(unrouted)}")
    started = time.monotonic()
    playback = Playback(
        client, package, manifest, paced=paced, strict=strict, cut_s=cut_s
    )
    with tempfile.TemporaryDirectory() as directory:
        async with _git_daemon(package, manifest.services, Path(directory)) as served:
            spec = manifest.workspace
            workspace = await client.create_workspace(
                package.path(spec.archive),
                setup=spec.setup,
                network=spec.network,
                resources=spec.resources,
                image=spec.image,
                consistency=spec.consistency,
            )
            try:
                return await _play(
                    client, workspace, playback, {**served, **routes}, started
                )
            finally:
                await workspace.delete()


async def _play(
    client: Haas,
    workspace: Workspace,
    playback: Playback,
    routes: dict[str, Target],
    started: float,
) -> Report:
    root = playback.root
    tools = playback.tools()
    thread = await workspace.create_thread(
        model=root.model,
        harness=root.harness,
        tools=tools,
        harness_options=root.harness_options,
        model_calls="client",
    )
    playback.threads[thread.id] = root.id
    async with (
        workspace.tunnel(routes=routes),
        client.responder([workspace], model=playback, tools=tools),
    ):
        for text in playback.inputs_after(root.id, 0):
            await thread.send(text)
        await playback.finished.wait()
        usage = await workspace.vm_usage()
    replayed = {
        recorded: await _command_results(client, replay_thread)
        for replay_thread, recorded in playback.threads.items()
    }
    return playback.report(replayed, usage, time.monotonic() - started)


class _AnyArguments(BaseModel):
    model_config = ConfigDict(extra="allow")


class Playback:
    """The `Model` a replay answers its threads with, and what it has played back so far: each
    recorded thread's next response, which replayed thread is which recorded one, and which
    commands' responses have been sent.

    Each request is answered as the recording answered it: the thread's next response, sent
    once every earlier command's response has been (so the workspace gets its commands in the
    recorded order) and, paced, once its recorded generation time has passed. A thread asking
    past the cut is answered with its last recorded response that made no tool calls, which
    ends its turn, so a thread waiting on it isn't left waiting."""

    def __init__(
        self,
        client: Haas,
        package: Package,
        manifest: Manifest,
        *,
        paced: bool,
        strict: bool,
        cut_s: float | None,
    ) -> None:
        self._client = client
        self._package = package
        self._paced = paced
        self._strict = strict
        self._cut_s = cut_s
        self.root = next(spec for spec in manifest.threads if spec.parent is None)
        self.name = self.root.model
        self._recorded_vm_usage = manifest.vm_usage
        self._unclaimed = [spec for spec in manifest.threads if spec.parent is not None]
        self._responses: dict[int, list[ModelResponse]] = {}
        self._endings: dict[int, ModelResponse] = {}
        self._answers: dict[int, list[ClientAnswer]] = {}
        self._inputs: dict[int, list[Input]] = {}
        self._commands: dict[int, list[Command]] = {}
        orders: dict[str, list[int]] = {}
        for spec in manifest.threads:
            events = package.events(spec.id)
            responses = [e for e in events if isinstance(e, ModelResponse)]
            self._endings[spec.id] = next(r for r in reversed(responses) if not r.calls)
            self._responses[spec.id] = [
                r for r in responses if cut_s is None or r.started_s < cut_s
            ]
            calls = {c for r in self._responses[spec.id] for c in r.calls}
            self._answers[spec.id] = [e for e in events if isinstance(e, ClientAnswer)]
            self._inputs[spec.id] = [e for e in events if isinstance(e, Input)]
            self._commands[spec.id] = [
                e for e in events if isinstance(e, Command) and e.call_id in calls
            ]
            for command in self._commands[spec.id]:
                orders.setdefault(command.call_id, []).append(command.order)
        self._orders = orders
        self._unsent = sorted(order for found in orders.values() for order in found)
        self._cursor = dict.fromkeys(self._responses, 0)
        self._before_cut = {t for t, responses in self._responses.items() if responses}
        self._answered = dict.fromkeys(self._answers, 0)
        self.threads: dict[int, int] = {}
        self._sent = asyncio.Condition()
        self.finished = asyncio.Event()
        self._desyncs: list[Desync] = []
        self._gate_timeouts: list[int] = []
        self._tasks: set[asyncio.Task[None]] = set()

    async def respond(self, call: ModelCall) -> list[dict[str, Any]]:
        arrived = time.monotonic()
        thread = self._claim(call)
        if thread is None:
            self._desyncs.append(
                Desync(
                    replay_thread=call.thread_id, thread=None, response=0, missing=[]
                )
            )
            return await self._stall()
        k = self._cursor[thread]
        responses = self._responses[thread]
        if k == len(responses):
            self._before_cut.discard(thread)
            if not self._before_cut:
                self.finished.set()
            logger.info(
                "Thread %d (replayed as %d): past the cut", thread, call.thread_id
            )
            return json.loads(self._package.get(self._endings[thread].events))
        if k:
            missing = unanswered(call.body, responses[k - 1].calls)
            if missing:
                self._desyncs.append(
                    Desync(
                        replay_thread=call.thread_id,
                        thread=thread,
                        response=k,
                        missing=missing,
                    )
                )
                if self._strict:
                    self.finished.set()
                    return await self._stall()
        response = responses[k]
        orders = [order for c in response.calls for order in self._orders.get(c, [])]
        if orders:
            await self._wait_turn(min(orders))
        if self._paced:
            await asyncio.sleep(
                max(0.0, arrived + response.generation_s - time.monotonic())
            )
        self._cursor[thread] = k + 1
        logger.info(
            "Thread %d (replayed as %d): response %d of %d, commands %s",
            thread,
            call.thread_id,
            k + 1,
            len(responses),
            orders,
        )
        async with self._sent:
            for order in orders:
                self._unsent.remove(order)
            self._sent.notify_all()
        inputs = self.inputs_after(thread, k + 1)
        if inputs:
            task = asyncio.create_task(self._send(call.thread_id, inputs))
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)
        return json.loads(self._package.get(response.events))

    def tools(self) -> list[Tool]:
        """The root's client tools, each answering with its thread's next recorded answer."""
        return [
            Tool(
                name=tool["name"],
                description=tool.get("description", ""),
                parameters=tool["parameters"],
                function=self._answer,
                arguments=_AnyArguments,
            )
            for tool in self.root.tools
        ]

    def inputs_after(self, thread: int, responses: int) -> list[str]:
        return [i.text for i in self._inputs[thread] if i.after == responses]

    def report(
        self,
        replayed: dict[int, dict[str, tuple[dict[str, Any], int]]],
        usage: VmUsage,
        wall_s: float,
    ) -> Report:
        """The report, given each recorded thread's replayed command results by call ID."""
        recorded_to_replay = {recorded: own for own, recorded in self.threads.items()}
        commands = []
        for thread, recorded_commands in self._commands.items():
            results = replayed.get(thread, {})
            for command in recorded_commands:
                result = results.get(command.call_id)
                commands.append(
                    CommandDrift(
                        thread=thread,
                        call_id=command.call_id,
                        order=command.order,
                        tool=command.request.get("tool", ""),
                        verdict=CommandDrift.verdict_of(
                            json.loads(self._package.get(command.result)),
                            None if result is None else result[0],
                        ),
                        recorded_ms=command.step_ms,
                        replayed_ms=None if result is None else result[1],
                    )
                )
        threads = [
            ThreadReport(
                thread=thread,
                replay_thread=recorded_to_replay.get(thread),
                recorded_responses=len(responses),
                replayed_responses=self._cursor[thread],
                first_divergence=min(
                    (
                        c.order
                        for c in commands
                        if c.thread == thread and c.verdict != "same"
                    ),
                    default=None,
                ),
            )
            for thread, responses in self._responses.items()
        ]
        return Report(
            wall_s=wall_s,
            paced=self._paced,
            cut_s=self._cut_s,
            threads=threads,
            commands=sorted(commands, key=lambda c: c.order),
            desyncs=self._desyncs,
            gate_timeouts=self._gate_timeouts,
            recorded_vm_usage=self._recorded_vm_usage,
            replayed_vm_usage=usage,
        )

    def _claim(self, call: ModelCall) -> int | None:
        """The recorded thread a request's thread replays: one seen before, or the subagent
        whose spawn prompt the request's input holds."""
        if call.thread_id not in self.threads:
            spec = matching_child(call.body, self._unclaimed)
            if spec is None:
                return None
            self._unclaimed.remove(spec)
            self.threads[call.thread_id] = spec.id
        return self.threads[call.thread_id]

    async def _wait_turn(self, order: int) -> None:
        """Waits until every command before `order` has had its response sent, or a minute."""
        try:
            async with self._sent:
                await asyncio.wait_for(
                    self._sent.wait_for(
                        lambda: not self._unsent or self._unsent[0] >= order
                    ),
                    GATE_TIMEOUT_S,
                )
        except TimeoutError:
            self._gate_timeouts.append(order)

    async def _answer(self, ctx: ToolContext) -> str:
        thread = self.threads[ctx.thread_id]
        index = self._answered[thread]
        self._answered[thread] = index + 1
        return self._answers[thread][index].output

    async def _send(self, thread_id: int, inputs: list[str]) -> None:
        for text in inputs:
            await self._client.thread(thread_id).send(text)

    async def _stall(self) -> list[dict[str, Any]]:
        """Never answers: the request stays open until the replay ends."""
        await asyncio.Future()
        raise AssertionError("an unresolved future never completes")


def unanswered(body: dict[str, Any], calls: list[str]) -> list[str]:
    """The `calls` whose output a model request's input doesn't carry."""
    answered = {
        item.get("call_id")
        for item in body.get("input", [])
        if isinstance(item, dict) and item.get("type", "").endswith("_output")
    }
    return [call for call in calls if call not in answered]


def matching_child(
    body: dict[str, Any], children: list[ThreadSpec]
) -> ThreadSpec | None:
    """The subagent whose spawn prompt is one of a model request's user messages."""
    said = {
        part.get("text")
        for item in body.get("input", [])
        if isinstance(item, dict) and item.get("role") == "user"
        for part in (item.get("content") or [])
        if isinstance(part, dict)
    }
    return next((spec for spec in children if spec.prompt in said), None)


async def _command_results(
    client: Haas, thread_id: int
) -> dict[str, tuple[dict[str, Any], int]]:
    """A thread's workspace results that no rollback deleted, by the call that asked for each:
    the result and how long it ran."""
    calls: dict[int, str] = {}
    results: dict[int, tuple[str, dict[str, Any], int]] = {}
    thread = client.thread(thread_id)
    after = 0
    while True:
        page = await thread.read(after, limit=1000)
        if not page.rows:
            break
        for row in page.rows:
            rolled_back = row.rolled_back
            if rolled_back is not None:
                results = {e: r for e, r in results.items() if e not in rolled_back}
            elif row.type == "request" and row.target == "workspace":
                native = row.data.get("native")
                if isinstance(native, str):
                    calls[row.event_id] = native
            elif row.responds_to in calls and row.command_time is not None:
                results[row.event_id] = (
                    calls[row.responds_to],
                    row.data["result"],
                    row.command_time.step_ms,
                )
        after = page.next
    return {call: (result, ms) for call, result, ms in results.values()}


@asynccontextmanager
async def _git_daemon(
    package: Package, services: Mapping[str, Service], directory: Path
) -> AsyncIterator[dict[str, Target]]:
    """Serves each Git service's repository, cloned bare from its bundle, from one
    `git daemon` that takes pushes, and yields the routes to it."""
    gits = {route: s for route, s in services.items() if isinstance(s, GitService)}
    if not gits:
        yield {}
        return
    for service in gits.values():
        clone = await asyncio.create_subprocess_exec(
            "git", "clone", "--bare", "--quiet",
            str(package.path(service.bundle)), str(directory / service.name),
        )  # fmt: skip
        if await clone.wait():
            raise RuntimeError(f"git clone of {service.bundle} failed")
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    daemon = await asyncio.create_subprocess_exec(
        "git", "daemon", "--reuseaddr", "--export-all", "--enable=receive-pack",
        f"--base-path={directory}", "--listen=127.0.0.1", f"--port={port}", str(directory),
    )  # fmt: skip
    try:
        await _wait_listening(port)
        yield dict.fromkeys(gits, f"127.0.0.1:{port}")
    finally:
        daemon.terminate()
        await daemon.wait()


async def _wait_listening(port: int) -> None:
    """Errors:
    - RuntimeError: nothing listens on `port` within 10 s."""
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        try:
            _, writer = await asyncio.open_connection("127.0.0.1", port)
        except OSError:
            await asyncio.sleep(0.05)
            continue
        writer.close()
        return
    raise RuntimeError(f"git daemon didn't listen on port {port}")
