import asyncio
from pathlib import Path

import pytest
from sim import answers
from sim.diagram import Diagram
from sim.scenario import Answer, At, Kill, Scenario, Send, Span, Start

ROOT = Path(__file__).resolve().parents[2]

ECHO = {
    "name": "echo",
    "description": "Echo the given text.",
    "parameters": {
        "type": "object",
        "properties": {"text": {"type": "string"}},
        "required": ["text"],
    },
}


@pytest.mark.parametrize("harness", ["codex", "opencode"])
def test_a_turn_with_a_client_tool_completes(tmp_path: Path, harness: str):
    scenario = Scenario(
        harness=harness,
        model="gpt-5.1-codex",
        tools=[ECHO],
        steps=[
            Start("haas"),
            Send("Echo hello"),
            Answer(
                "model",
                answers.calls("r1", ("call_1", "echo", {"text": "hello"})),
                expect={"body": {"input": [{"role": "user"}]}},
            ),
            At(Span("thread_lease::commit", "haas", nth=3)),
            Answer(
                "client",
                answers.output("hello"),
                expect={"name": "echo", "arguments": {"text": "hello"}},
            ),
            Answer(
                "model",
                answers.text("r2", "Done."),
                expect={
                    "body": {
                        "input": [{"type": "function_call_output", "call_id": "call_1"}]
                    }
                },
            ),
        ],
    )
    recorded = asyncio.run(scenario.run(tmp_path))
    Diagram.in_docs(ROOT / "src/lib.rs", "A turn, end to end").check(recorded)


@pytest.mark.parametrize("harness", ["codex", "opencode"])
def test_a_turn_resumes_after_a_crash_once_its_client_request_is_committed(
    tmp_path: Path, harness: str
):
    scenario = Scenario(
        harness=harness,
        model="gpt-5.1-codex",
        tools=[ECHO],
        consistency={"workspace": True},
        steps=[
            Start("api", "api"),
            Start("harness", "harness"),
            Start("workspace", "workspace"),
            Send("Echo hello"),
            Answer("model", answers.calls("r1", ("call_1", "echo", {"text": "hello"}))),
            At(Span("thread_lease::commit", "harness", nth=3), Kill("harness")),
            Start("harness", "harness"),
            Answer(
                "client",
                answers.output("hello"),
                expect={"name": "echo", "arguments": {"text": "hello"}},
            ),
            Answer(
                "model",
                answers.text("r2", "Done."),
                expect={
                    "body": {
                        "input": [{"type": "function_call_output", "call_id": "call_1"}]
                    }
                },
            ),
        ],
    )
    asyncio.run(scenario.run(tmp_path))
