"""Scripted completions with independent, inspectable progress per HaaS session."""

from copy import deepcopy
from dataclasses import dataclass
from threading import Lock
from typing import Any
from .steps import CallTool, Reply, Step, ToolSuccess, ToolFailure, ModelResponse


@dataclass(frozen=True)
class ToolCall:
    name: str
    arguments: dict[str, Any]
    id: str


@dataclass(frozen=True)
class Completion:
    text: str = ""
    tool_calls: tuple[ToolCall, ...] = ()


@dataclass(frozen=True)
class Progress:
    total: int
    completed: int
    remaining: int
    errors: tuple[str, ...]


class ReplayMismatch(ValueError):
    pass


class LLMReplay:
    def __init__(self, completions: dict[str, list[Step]]):
        self._completions = tuple(
            (agent, step)
            for agent, steps in completions.items()
            for step in deepcopy(steps)
        )
        self._claimed: set[int] = set()
        self._pending: dict[str, tuple[int, CallTool]] = {}
        self._tool_requests: list[dict[str, Any]] = []
        self._completed: set[int] = set()
        self._requests: list[dict[str, Any]] = []
        self._errors: list[str] = []
        self._lock = Lock()

    def take(self, agent: str, body: dict[str, Any]) -> tuple[int, Completion]:
        """Consume the next expectation for this agent; mismatches fail the run."""
        with self._lock:
            self._requests.append({**deepcopy(body), "agent": agent})
            if self._errors:
                raise ReplayMismatch(f"Replay already failed: {self._errors[0]}")

            if any(self._completions[i][0] == agent for i, _ in self._pending.values()):
                error = (
                    f"Agent {agent!r} requested a completion before its tool executed"
                )
                self._errors.append(error)
                raise ReplayMismatch(error)

            # Each agent consumes its own script, regardless of model or interleaving.
            index = next(
                (
                    i
                    for i, (name, _) in enumerate(self._completions)
                    if i not in self._claimed and name == agent
                ),
                None,
            )
            if index is None:
                error = f"No remaining completion for agent {agent!r}"
                self._errors.append(error)
                raise ReplayMismatch(error)

            self._claimed.add(index)
            step = self._completions[index][1]
            if isinstance(step, Reply):
                return index, Completion(text=step.text)
            calls = step.tool_calls if isinstance(step, ModelResponse) else [step]
            text = step.text if isinstance(step, ModelResponse) else ""
            tool_calls = []
            for position, call in enumerate(calls):
                call_id = f"call_replay_{index}_{position}"
                self._pending[call_id] = (index, call)
                tool_calls.append(ToolCall(call.name, call.arguments, call_id))
            return index, Completion(text=text, tool_calls=tuple(tool_calls))

    def execute_tool(self, data: dict[str, Any]) -> ToolSuccess | ToolFailure:
        with self._lock:
            self._tool_requests.append(deepcopy(data))
            if self._errors:
                raise ReplayMismatch(self._errors[0])
            call_id = data.get("call_id")
            pending = self._pending.get(call_id) if isinstance(call_id, str) else None
            step = pending[1] if pending is not None else None
            if (
                not isinstance(call_id, str)
                or not isinstance(step, CallTool)
                or data.get("tool") != step.name
                or data.get("args") != step.arguments
            ):
                error = f"Unexpected tool request: {data}"
                self._errors.append(error)
                raise ReplayMismatch(error)
            del self._pending[call_id]
            return step.result

    @property
    def tool_requests(self) -> list[dict[str, Any]]:
        with self._lock:
            return deepcopy(self._tool_requests)

    def complete(self, index: int) -> None:
        with self._lock:
            self._completed.add(index)

    def interrupted(self, index: int) -> None:
        with self._lock:
            if index not in self._completed:
                self._errors.append(f"Completion {index}: response stream interrupted")

    @property
    def requests(self) -> list[dict[str, Any]]:
        with self._lock:
            return deepcopy(self._requests)

    @property
    def progress(self) -> Progress:
        with self._lock:
            waiting = {index for index, _ in self._pending.values()}
            completed = len(self._completed - waiting)
            return Progress(
                len(self._completions),
                completed,
                len(self._completions) - completed,
                tuple(self._errors),
            )

    def assert_complete(self) -> None:
        progress = self.progress
        if progress.remaining or progress.errors:
            raise AssertionError(f"Replay incomplete: {progress}")


class MockLLM:
    def __init__(self):
        self._sessions: dict[str, LLMReplay] = {}
        self._lock = Lock()

    def add_session(
        self, session_id: str, completions: dict[str, list[Step]]
    ) -> LLMReplay:
        with self._lock:
            if session_id in self._sessions:
                raise ValueError(f"Session already registered: {session_id}")
            replay = LLMReplay(completions)
            self._sessions[session_id] = replay
            return replay

    def get_session(self, session_id: str) -> LLMReplay:
        with self._lock:
            return self._sessions[session_id]
