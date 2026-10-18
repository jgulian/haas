"""Scenarios: everything a test does to HaaS's processes and one thread, as the processes it
starts and a list of steps run in order. The scenario passes when every step completes, the
thread's last turn finishes, nothing panicked and every request has exactly one answer, and
returns what it recorded for checking against a diagram. Start at Scenario: run starts its
processes with run_services, the way a profile's serve does, and drive runs the steps against
them."""

import asyncio
import json
from collections import Counter
from collections.abc import Sequence
from contextlib import AsyncExitStack
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .api import Api, Request
from .diagram import CLIENT, Mark, Recorded
from .process import Process, run_services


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
class Finish:
    """Waits until the turn the last Send started has finished, so the next Send starts a new
    turn instead of joining it."""


@dataclass(frozen=True)
class Kill:
    """Kills the named process and everything it started, at once."""

    process: str


@dataclass(frozen=True)
class Start:
    """Starts the process `name` again after a Kill: the same service, on the same port and
    log."""

    name: str


@dataclass(frozen=True)
class Ended:
    """Waits until the span `name`, like `thread_lease::commit`, has ended `nth` times in the
    trace of the process named `process`, counting every start of it, then runs `action`.
    Without an action it only waits, so the steps after it happen after the span. The trace
    is polled, so the action lands shortly after the span ends, not exactly at it."""

    name: str
    process: str
    nth: int = 1
    action: Kill | None = None


Step = Send | Answer | Finish | Ended | Kill | Start


@dataclass(frozen=True)
class Scenario:
    """A thread's configuration, its workspace's consistency settings, the processes it starts
    with, the environment every process gets beyond its own, and the steps run against it."""

    steps: Sequence[Step]
    harness: str
    model: str
    # How long drive() lets the steps take, in seconds: about three times what they take on an
    # idle machine, and at least 30.
    timeout: float
    tools: Sequence[dict[str, Any]] = ()
    consistency: dict[str, bool] = field(default_factory=dict)
    env: dict[str, str] = field(default_factory=dict)
    # The processes started before the steps, by name, each running "all", "api", "harness"
    # or "workspace".
    services: dict[str, str] = field(default_factory=lambda: {"haas": "all"})

    async def run(self, directory: Path) -> list[Recorded]:
        """Runs the scenario's processes, sharing the database and file store in `directory`,
        around drive(), and returns what the run recorded: the client's marks and every
        process's span trace. See run_services."""
        return await run_services(self.services, directory, self.env, self.drive)

    async def drive(self, processes: dict[str, Process]) -> list[Recorded]:
        """Runs the steps against `processes`, by name, within the timeout, and returns the
        client's marks: `send` as it sends a message and `read` for its first read of the log
        after, `request` and `answer` for each answered request, and `turn_finished` for each
        turn.

        Steps:
        1. Create the workspace and the thread through the first process that serves the API,
           which the scenario talks to from then on, and connect a responder, which gets every
           open request.
        2. Run each step in order. Each Start of the process the scenario talks to connects a
           new responder. Answer takes the thread's requests in the order they arrive.
        3. Wait for the thread's last turn to finish, and check that every request has exactly
           one answer.

        Assumptions: `processes` are running, and one serves the API.
        """
        marks: list[Recorded] = []
        await asyncio.wait_for(self._steps(processes, marks), self.timeout)
        return marks

    async def _steps(
        self, processes: dict[str, Process], marks: list[Recorded]
    ) -> None:
        served = next(process for process in processes.values() if process.serves_api)
        async with AsyncExitStack() as stack:
            api = await stack.enter_async_context(Api(served.url))
            workspace = await api.create_workspace(self.consistency)
            thread = await api.create_thread(
                workspace, harness=self.harness, model=self.model, tools=self.tools
            )

            def mark(name: str) -> None:
                fields = {"thread": thread, "workspace": workspace}
                client_mark = Mark("client", name)
                marks.append(
                    Recorded(datetime.now(UTC), CLIENT, client_mark, fields=fields)
                )

            responder = await stack.enter_async_context(api.responder([workspace]))
            sent = 0
            for index, step in enumerate(self.steps, 1):
                match step:
                    case Start(name):
                        processes[name].start()
                        if processes[name] is served:
                            responder = await stack.enter_async_context(
                                api.responder([workspace])
                            )
                    case Send(text):
                        mark("send")
                        sent = await api.send(thread, text)
                        # A client follows the log from its message, as the SDK does.
                        await api.read(thread, sent)
                        mark("read")
                    case Answer():
                        request = await responder.next()
                        mark("request")
                        _check(index, step, request)
                        mark("answer")
                        reply = await responder.answer(request, step.answer)
                        assert reply["type"] == "accepted", reply
                    case Finish():
                        await api.finish_turn(thread, sent)
                        mark("turn_finished")
                    case Ended(name, process, nth, action):
                        await _wait_for_end(processes[process], process, name, nth)
                        if action is not None:
                            processes[action.process].kill()
                    case Kill(name):
                        processes[name].kill()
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


async def _wait_for_end(process: Process, called: str, name: str, nth: int) -> None:
    """Waits until the trace of `process`, the one named `called`, holds `nth` ends of the
    span `name`."""
    end = Mark("end", name)
    while True:
        if process.trace.exists():
            recorded = Recorded.in_trace(process.trace, called)
            ended = sum(entry.mark == end for entry in recorded)
            if ended >= nth:
                return
        await asyncio.sleep(0.05)
