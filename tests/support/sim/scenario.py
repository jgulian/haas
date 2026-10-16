"""Scenarios: everything a test does to HaaS's processes and one thread, as a list of steps run
in order. The scenario passes when every step completes, the thread's last turn finishes,
nothing panicked and every request has exactly one answer, and returns what it recorded for
checking against a diagram. Start at Scenario."""

import asyncio
import json
import re
from collections import Counter
from collections.abc import Sequence
from contextlib import AsyncExitStack
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .api import Api, Request
from .diagram import Mark, Recorded, read_trace
from .process import Process

# Escape sequences the log's colors are written with.
COLOR = re.compile(r"\x1b\[[0-9;]*m")


@dataclass(frozen=True)
class Send:
    """Sends a user message to the thread."""

    text: str


@dataclass(frozen=True)
class Answer:
    """Waits for the thread's next request, checks it, and answers it.

    `expect` is a partial match on the request's data, which is what the model or client
    receives: a dict matches when each of its keys matches, a list when its items match items
    of the request's list in order, with others allowed between them, and anything else when
    it's equal.
    """

    target: str
    answer: dict[str, Any]
    expect: Any = field(default_factory=dict)


@dataclass(frozen=True)
class Span:
    """The `nth` time a tracing span logs a line in the process named `process`, counting
    every start of it. The span is named by module and function, like
    `thread_lease::commit`, and logs a line when something inside it does, such as `ret`'s
    record of its return."""

    name: str
    process: str
    nth: int = 1

    def logged(self, line: str) -> bool:
        module, function = self.name.split("::")
        pattern = rf"[\s:]{function}(\{{[^}}]*\}})?: haas::(\w+::)*{module}: "
        return re.search(pattern, COLOR.sub("", line)) is not None


@dataclass(frozen=True)
class Finish:
    """Waits until the turn the last Send started has finished, so the next Send starts a new
    turn instead of joining it."""


@dataclass(frozen=True)
class Kill:
    """Kills the named process and everything it started, at once."""

    process: str


@dataclass(frozen=True)
class Pause:
    """Freezes the named process and everything it started for `seconds`."""

    process: str
    seconds: float


@dataclass(frozen=True)
class Start:
    """Starts the process `name` running `service`: "all", "api", "harness" or "workspace".
    A name started again after a Kill runs the same service on the same port and log."""

    name: str
    service: str = "all"


@dataclass(frozen=True)
class At:
    """Waits until the span has logged, then runs `action`. Without an action it only waits,
    so the steps after it happen after the span.

    Spans are read from the process's log, so the action lands shortly after the span, not
    exactly at it."""

    span: Span
    action: Kill | Pause | None = None


@dataclass(frozen=True)
class Ended:
    """Waits until the span `name`, like `qemu::kill`, has ended `nth` times in the trace of the
    process named `process`. Unlike At, it sees spans that log no lines of their own."""

    name: str
    process: str
    nth: int = 1


Step = Send | Answer | Finish | At | Ended | Kill | Pause | Start


@dataclass(frozen=True)
class Scenario:
    """A thread's configuration, its workspace's consistency settings, the environment every
    process gets beyond its own, and the steps run against it."""

    steps: Sequence[Step]
    harness: str
    model: str
    # How long run() lets the steps take, in seconds: about three times what they take on an
    # idle machine, and at least 30.
    timeout: float
    tools: Sequence[dict[str, Any]] = ()
    consistency: dict[str, bool] = field(default_factory=dict)
    env: dict[str, str] = field(default_factory=dict)

    async def run(self, directory: Path) -> list[Recorded]:
        """Runs the steps with processes that share the database and file store in
        `directory`, checks the result, and returns what the run recorded: every process's span
        trace and the client's marks: `send` as it sends a message and `read` for its first read
        of the log after, `request` and `answer` for each answered request, and
        `turn_finished` for each turn.

        Steps:
        1. Run each step in order. The first Start of a process that serves the API also
           creates the workspace and the thread, and the scenario talks to that process from
           then on. Each Start of it connects a responder, which gets every open request.
           Answer takes the thread's requests in the order they arrive.
        2. Wait for the thread's last turn to finish, then check for panics in every process
           and that every request has exactly one answer.

        Assumptions: a process that serves the API starts before any Send or Answer.
        """
        processes: dict[str, Process] = {}
        marks: list[Recorded] = []
        try:
            await asyncio.wait_for(self._run(directory, processes, marks), self.timeout)
        finally:
            for process in processes.values():
                process.stop()
        panics = [line for process in processes.values() for line in process.panicked()]
        assert not panics, "\n".join(panics)

        return marks + [
            entry
            for process in processes.values()
            for entry in read_trace(process.trace)
        ]

    async def _run(
        self, directory: Path, processes: dict[str, Process], marks: list[Recorded]
    ) -> None:
        def mark(name: str) -> None:
            marks.append(Recorded(datetime.now(UTC), Mark("client", name)))

        async with AsyncExitStack() as stack:
            api: Api | None = None
            responder = None
            workspace = thread = sent = 0
            for index, step in enumerate(self.steps, 1):
                match step:
                    case Start(name, service):
                        if name not in processes:
                            processes[name] = Process.service(
                                service, name, directory, self.env
                            )
                        process = processes[name]
                        process.start()
                        if service not in ("all", "api"):
                            continue
                        if api is None:
                            api = await stack.enter_async_context(Api(process.url))
                            workspace = await api.create_workspace(self.consistency)
                            thread = await api.create_thread(
                                workspace,
                                harness=self.harness,
                                model=self.model,
                                tools=self.tools,
                            )
                        if api.url == process.url:
                            responder = await stack.enter_async_context(
                                api.responder([workspace])
                            )
                    case Send(text):
                        assert api is not None
                        mark("send")
                        sent = await api.send(thread, text)
                        # A client follows the log from its message, as the SDK does.
                        await api.read(thread, sent)
                        mark("read")
                    case Answer():
                        assert responder is not None
                        request = await responder.next()
                        mark("request")
                        _check(index, step, request)
                        mark("answer")
                        reply = await responder.answer(request, step.answer)
                        assert reply["type"] == "accepted", reply
                    case Finish():
                        assert api is not None
                        await api.finish_turn(thread, sent)
                        mark("turn_finished")
                    case Ended(name, process, nth):
                        await _wait_for_end(processes[process], name, nth)
                    case At(span, action):
                        await _wait_for_span(processes[span.process], span)
                        if action is not None:
                            await _act(processes, action)
                    case Kill() | Pause():
                        await _act(processes, step)
            assert api is not None
            await api.finish_turn(thread, sent)
            mark("turn_finished")
            rows = await api.log(thread)
        answers = Counter(row.responds_to for row in rows if row.responds_to)
        unanswered = [
            row.event_id
            for row in rows
            if row.type == "request" and answers[row.event_id] != 1
        ]
        assert not unanswered, f"Requests without exactly one answer: {unanswered}"


def _check(index: int, step: Answer, request: Request) -> None:
    assert request.target == step.target and _matches(request.data, step.expect), (
        f"Step {index} expected a {step.target} request containing\n"
        f"{json.dumps(step.expect, indent=2)}\ngot a {request.target} request\n"
        f"{json.dumps(request.data, indent=2)[:4000]}"
    )


def _matches(actual: Any, expected: Any) -> bool:
    if isinstance(expected, dict):
        return isinstance(actual, dict) and all(
            key in actual and _matches(actual[key], value)
            for key, value in expected.items()
        )
    if isinstance(expected, list):
        if not isinstance(actual, list):
            return False
        items = iter(actual)
        return all(any(_matches(item, wanted) for item in items) for wanted in expected)
    return actual == expected


async def _wait_for_span(process: Process, span: Span) -> None:
    """Waits until the log holds `span.nth` complete lines from the span."""
    while True:
        lines = process.log.read_bytes().split(b"\n")[:-1]
        logged = sum(span.logged(line.decode(errors="replace")) for line in lines)
        if logged >= span.nth:
            return
        await asyncio.sleep(0.05)


async def _wait_for_end(process: Process, name: str, nth: int) -> None:
    """Waits until the process's trace holds `nth` ends of the span `name`."""
    end = Mark("end", name)
    while True:
        if process.trace.exists():
            ended = sum(entry.mark == end for entry in read_trace(process.trace))
            if ended >= nth:
                return
        await asyncio.sleep(0.2)


async def _act(processes: dict[str, Process], action: Kill | Pause) -> None:
    match action:
        case Kill(name):
            processes[name].kill()
        case Pause(name, seconds):
            processes[name].stall()
            await asyncio.sleep(seconds)
            processes[name].resume()
