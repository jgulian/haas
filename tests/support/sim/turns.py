"""Turns that tests and profiles share, so both run exactly the same thing. Start at
client_tool_turn."""

from . import answers
from .scenario import Answer, At, Finish, Scenario, Send, Span, Start, Step

# A client tool that echoes its argument.
ECHO = {
    "name": "echo",
    "description": "Echo the given text.",
    "parameters": {
        "type": "object",
        "properties": {"text": {"type": "string"}},
        "required": ["text"],
    },
}


def client_tool_turn(harness: str, turns: int = 1) -> Scenario:
    """`turns` turns in a row on one thread, in one process running every service. In each,
    the model calls `echo`, the client answers it, and the model replies, so a turn takes both
    of the turn diagram's branches: workspace requests (the harness's metadata and clock) and
    model and client requests. The first turn waits for the workspace's VM to be built; later
    ones find it running."""
    steps: list[Step] = [Start("haas")]
    for turn in range(turns):
        call = f"call_{turn + 1}"
        if turn:
            steps.append(Finish())
        steps += [
            Send(f"Echo hello {turn + 1}"),
            Answer(
                "model",
                answers.calls(f"r{2 * turn + 1}", (call, "echo", {"text": "hello"})),
                expect={"body": {"input": [{"role": "user"}]}},
            ),
        ]
        if not turn:
            steps.append(At(Span("thread_lease::commit", "haas", nth=3)))
        steps += [
            Answer(
                "client",
                answers.output("hello"),
                expect={"name": "echo", "arguments": {"text": "hello"}},
            ),
            Answer(
                "model",
                answers.text(f"r{2 * turn + 2}", "Done."),
                expect={
                    "body": {
                        "input": [{"type": "function_call_output", "call_id": call}]
                    }
                },
            ),
        ]
    # The first turn, which builds the VM, takes about 20 seconds.
    return Scenario(
        harness=harness,
        model="gpt-5.1-codex",
        timeout=60 * turns,
        tools=[ECHO],
        steps=steps,
    )
