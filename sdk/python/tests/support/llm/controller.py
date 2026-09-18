import copy
import json
from dataclasses import dataclass, field
from threading import Lock

from .models import Step, ToolResult, UserMessage


class ScenarioError(ValueError):
    pass


@dataclass
class Lane:
    steps: list[Step]
    cursor: int = 0


@dataclass
class Scenario:
    agents: dict[str, Lane]
    requests: list[dict] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)


class Controller:
    def __init__(self):
        self._sessions: dict[str, Scenario] = {}
        self._lock = Lock()

    def program(self, session_id: str, agents: dict[str, list[Step]]) -> None:
        if not session_id or not agents or any(not agent for agent in agents):
            raise ScenarioError("Session and agent names must be nonempty")
        with self._lock:
            if session_id in self._sessions:
                raise ScenarioError(f"Session {session_id} already has a scenario")
            self._sessions[session_id] = Scenario(
                {agent: Lane(copy.deepcopy(steps)) for agent, steps in agents.items()}
            )

    def respond(self, session_id: str, agent: str, body: dict) -> tuple[Step, int]:
        with self._lock:
            scenario = self._session(session_id)
            record = {"agent": agent, "body": copy.deepcopy(body), "step": None}
            scenario.requests.append(record)
            try:
                lane = scenario.agents.get(agent)
                if lane is None:
                    raise ScenarioError(f"Unexpected agent {agent!r}")
                if lane.cursor >= len(lane.steps):
                    raise ScenarioError(f"Exhausted steps for agent {agent!r}")
                step = lane.steps[lane.cursor]
                self._validate(step, body)
            except ScenarioError as error:
                detail = f"Session {session_id}, agent {agent}: {error}"
                scenario.errors.append(detail)
                record["error"] = detail
                raise ScenarioError(detail) from error

            index = lane.cursor
            record["step"] = index
            lane.cursor += 1
            return step, index

    @staticmethod
    def _validate(step: Step, body: dict) -> None:
        messages = body.get("messages")
        if not isinstance(messages, list) or any(
            not isinstance(m, dict) for m in messages
        ):
            raise ScenarioError("Expected a messages array")
        for expected in step.expect:
            if isinstance(expected, UserMessage):
                candidates = [m for m in messages if m.get("role") == "user"][-1:]
            elif isinstance(expected, ToolResult):
                candidates = [
                    m
                    for m in messages
                    if m.get("role") == "tool"
                    and m.get("tool_call_id") == expected.call_id
                ]
            if not any(
                expected.contains
                in (
                    m["content"]
                    if isinstance(m.get("content"), str)
                    else json.dumps(m.get("content"), ensure_ascii=False)
                )
                for m in candidates
            ):
                raise ScenarioError(f"Unmatched expectation: {expected!r}")

    def _session(self, session_id: str) -> Scenario:
        try:
            return self._sessions[session_id]
        except KeyError as error:
            raise ScenarioError(f"No scenario for session {session_id!r}") from error

    def status(self, session_id: str) -> dict:
        with self._lock:
            scenario = self._session(session_id)
            agents = {
                agent: {
                    "cursor": lane.cursor,
                    "total": len(lane.steps),
                    "remaining": sum(
                        not step.optional for step in lane.steps[lane.cursor :]
                    ),
                }
                for agent, lane in scenario.agents.items()
            }
            return copy.deepcopy(
                {
                    "agents": agents,
                    "requests": scenario.requests,
                    "errors": scenario.errors,
                    "done": not scenario.errors
                    and all(lane["remaining"] == 0 for lane in agents.values()),
                }
            )
