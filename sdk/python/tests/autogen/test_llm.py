import json
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier, Thread

import httpx
import pytest
from support.llm import (
    Controller,
    MockLLM,
    Reasoning,
    ScenarioError,
    Step,
    Text,
    ToolCall,
    ToolResult,
    UserMessage,
)
from support.llm.protocol import stream
from support.llm.server import Server


def message(role, content, **fields):
    return {"role": role, "content": content, **fields}


def test_sequences_match_tool_results_without_consuming_on_failure():
    controller = Controller()
    controller.program(
        "session",
        {
            "build": [
                Step(
                    parts=(
                        ToolCall(
                            name="read", arguments={"path": "file"}, call_id="read_1"
                        ),
                    ),
                    expect=(UserMessage(contains="read file"),),
                ),
                Step(
                    parts=(Text(text="done"),),
                    expect=(ToolResult(call_id="read_1", contains="hello"),),
                ),
            ]
        },
    )
    controller.respond(
        "session", "build", {"messages": [message("user", "please read file")]}
    )
    with pytest.raises(ScenarioError, match="Unmatched expectation"):
        controller.respond(
            "session",
            "build",
            {"messages": [message("tool", "hello", tool_call_id="wrong")]},
        )
    assert controller.status("session")["agents"]["build"]["cursor"] == 1
    _, index = controller.respond(
        "session",
        "build",
        {"messages": [message("tool", "hello", tool_call_id="read_1")]},
    )
    assert index == 1
    status = controller.status("session")
    assert not status["done"]  # A later success must not hide the earlier mismatch.
    assert len(status["requests"]) == 3
    assert status["errors"]


def test_sessions_and_agents_are_isolated_under_concurrency():
    controller = Controller()
    count = 10
    barrier = Barrier(count)
    for index in range(count):
        controller.program(
            str(index),
            {
                "build": [
                    Step(parts=(Text(text=f"{index}:{step}"),)) for step in range(4)
                ],
                "title": [Step(parts=(Text(text="title"),))],
            },
        )

    def run(index):
        barrier.wait(timeout=5)
        for expected in range(4):
            step, cursor = controller.respond(str(index), "build", {"messages": []})
            assert cursor == expected
            assert step.parts[0].text == f"{index}:{expected}"
            if expected == 1:
                controller.respond(str(index), "title", {"messages": []})
        assert controller.status(str(index))["done"]

    with ThreadPoolExecutor(max_workers=count) as pool:
        list(pool.map(run, range(count)))


def test_missing_exhausted_and_unexpected_scenarios_fail():
    controller = Controller()
    with pytest.raises(ScenarioError, match="No scenario"):
        controller.respond("missing", "build", {"messages": []})
    controller.program("s", {"build": [Step(parts=(Text(text="done"),))]})
    assert not controller.status("s")["done"]
    with pytest.raises(ScenarioError, match="already"):
        controller.program("s", {"build": []})
    with pytest.raises(ScenarioError, match="Unexpected agent"):
        controller.respond("s", "compaction", {"messages": []})
    controller.respond("s", "build", {"messages": []})
    with pytest.raises(ScenarioError, match="Exhausted"):
        controller.respond("s", "build", {"messages": []})


def test_stream_preserves_parts_and_fragments_multiple_tool_calls():
    calls = [
        ToolCall(name="read", arguments={"path": "héllo"}, call_id="a"),
        ToolCall(name="bash", arguments={"command": "pwd"}, call_id="b"),
    ]
    step = Step(
        parts=(Reasoning(text="think"), Text(text="hello"), *calls), chunk_size=2
    )
    frames = list(stream(step, response_id="id", model="mock"))
    assert frames[-1] == b"data: [DONE]\n\n"
    chunks = [
        json.loads(frame.decode().removeprefix("data: ")) for frame in frames[:-1]
    ]
    assert chunks[-1]["choices"][0]["finish_reason"] == "tool_calls"
    deltas = [chunk["choices"][0]["delta"] for chunk in chunks]
    assert "".join(delta.get("reasoning_content", "") for delta in deltas) == "think"
    assert "".join(delta.get("content", "") for delta in deltas) == "hello"
    for index, call in enumerate(calls):
        pieces = [
            tool
            for delta in deltas
            for tool in delta.get("tool_calls", [])
            if tool["index"] == index
        ]
        assert pieces[0]["id"] == call.call_id
        assert len(pieces) > 2
        assert (
            json.loads("".join(piece["function"]["arguments"] for piece in pieces))
            == call.arguments
        )


@pytest.fixture
def mock_server():
    server = Server(("127.0.0.1", 0))
    worker = Thread(target=server.serve_forever, daemon=True)
    worker.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}"
    finally:
        server.shutdown()
        server.server_close()
        worker.join(timeout=5)


def test_http_program_stream_and_assertions(mock_server):
    mock = MockLLM(mock_server)
    mock.program(
        "s",
        {
            "build": [
                Step(parts=(Text(text="hello"),), expect=(UserMessage(contains="hi"),))
            ],
            "title": [Step(parts=(Text(text="greeting"),), optional=True)],
        },
    )
    with pytest.raises(AssertionError):
        mock.assert_done("s")
    response = httpx.post(
        f"{mock_server}/v1/chat/completions",
        headers={
            "x-haas-session-id": "s",
            "x-haas-agent": "build",
        },
        json={"messages": [message("user", "hi")], "stream": True},
    )
    assert response.status_code == 200
    assert response.text.endswith("data: [DONE]\n\n")
    mock.assert_done("s")
    assert mock.status("s")["requests"][0]["step"] == 0

    extra = httpx.post(
        f"{mock_server}/v1/chat/completions",
        headers={
            "x-haas-session-id": "s",
            "x-haas-agent": "build",
        },
        json={"messages": [], "stream": True},
    )
    assert extra.status_code == 400
    with pytest.raises(AssertionError, match="Exhausted"):
        mock.assert_done("s")


def test_http_rejects_invalid_scenarios_and_missing_headers(mock_server):
    response = httpx.put(
        f"{mock_server}/scenarios/s",
        json={"agents": {"build": [{"parts": [], "chunk_size": 0}]}},
    )
    assert response.status_code == 400
    assert httpx.get(f"{mock_server}/scenarios/s").status_code == 404
    assert (
        httpx.post(
            f"{mock_server}/v1/chat/completions", json={"messages": [], "stream": True}
        ).status_code
        == 400
    )
    assert httpx.post(f"{mock_server}/unknown", json={}).status_code == 404
