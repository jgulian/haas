"""Unified replay ordering and tool outcomes through both HTTP adapters."""

import pytest
from fastapi.testclient import TestClient
from src.replay import CallTool, Text, Step, ToolSuccess, ToolFailure, MockLLM
from src.replay.api import create_app
from src.replay.tools import MockTools


@pytest.fixture
def replay_client():
    mock = MockLLM()
    app = create_app(mock)
    app.include_router(MockTools(mock).router())
    with TestClient(app) as client:
        client.put("/workspaces/1", json={}).raise_for_status()
        yield mock, client


def completion(client, agent="build"):
    return client.post(
        "/v1/chat/completions",
        headers={"X-HaaS-Session-ID": "1", "X-HaaS-Agent": agent},
        json={"model": "same-model", "messages": []},
    )


def tool(client, call_id, path="/a"):
    return client.post(
        "/sessions/1/tools",
        json={
            "tool_data": {
                "call_id": call_id,
                "tool": "read",
                "args": {"filePath": path},
            }
        },
    )


def script(outcome):
    return {
        "build": [
            Step(
                parts=[
                    CallTool(name="read", arguments={"filePath": "/a"}, result=outcome)
                ]
            ),
            Step(parts=[Text(text="finished")]),
        ],
        "title": [Step(parts=[Text(text="title")])],
    }


@pytest.mark.parametrize(
    "outcome,status", [(ToolSuccess("A"), 200), (ToolFailure("Missing file"), 500)]
)
def test_expected_outcome_advances_script(replay_client, outcome, status):
    mock, client = replay_client
    replay = mock.add_session("1", script(outcome))
    choice = completion(client).json()["choices"][0]
    assert choice["finish_reason"] == "tool_calls"
    call_id = choice["message"]["tool_calls"][0]["id"]
    assert replay.progress.completed == 0  # Tool response still outstanding.
    completion(client, "title").raise_for_status()  # Other agents are independent.
    with pytest.raises(AssertionError):
        replay.assert_complete()
    result = tool(client, call_id)
    assert result.status_code == status
    assert result.json() == (
        {"output": "A"} if status == 200 else {"detail": "Missing file"}
    )
    assert completion(client).json()["choices"][0]["message"]["content"] == "finished"
    replay.assert_complete()
    assert len(replay.tool_requests) == 1
    client.delete("/workspaces/1").raise_for_status()
    assert tool(client, call_id).status_code == 404


@pytest.mark.parametrize(
    "violation",
    ["before_call", "wrong_id", "wrong_args", "duplicate", "llm_before_tool"],
)
def test_ordering_mismatch_fails_replay(replay_client, violation):
    mock, client = replay_client
    replay = mock.add_session("1", script(ToolSuccess("A")))
    if violation == "before_call":
        result = tool(client, "unknown")
    else:
        call_id = completion(client).json()["choices"][0]["message"]["tool_calls"][0][
            "id"
        ]
        if violation == "llm_before_tool":
            result = completion(client)
        elif violation == "wrong_args":
            result = tool(client, call_id, "/wrong")
        elif violation == "wrong_id":
            result = tool(client, "unknown")
        else:
            tool(client, call_id).raise_for_status()
            result = tool(client, call_id)
    assert result.status_code == 409
    assert completion(client).status_code == 409
    with pytest.raises(AssertionError):
        replay.assert_complete()


@pytest.mark.parametrize("early_next", [False, True])
def test_batch_results_can_arrive_out_of_order(replay_client, early_next):

    mock, client = replay_client
    replay = mock.add_session(
        "1",
        {
            "build": [
                Step(
                    parts=[
                        Text(text="Reading two files."),
                        CallTool(
                            name="read",
                            arguments={"filePath": "/a"},
                            result=ToolSuccess("A"),
                        ),
                        CallTool(
                            name="read",
                            arguments={"filePath": "/b"},
                            result=ToolFailure("B missing"),
                        ),
                    ]
                ),
                Step(parts=[Text(text="finished")]),
            ]
        },
    )
    choice = completion(client).json()["choices"][0]
    assert choice["message"]["content"] == "Reading two files."
    calls = choice["message"]["tool_calls"]
    assert len(calls) == 2
    assert calls[0]["id"] != calls[1]["id"]
    assert tool(client, calls[1]["id"], "/b").status_code == 500
    assert replay.progress.completed == 0
    if early_next:
        assert completion(client).status_code == 409
        with pytest.raises(AssertionError):
            replay.assert_complete()
    else:
        assert tool(client, calls[0]["id"]).json() == {"output": "A"}
        assert replay.progress.completed == 1
        assert completion(client).status_code == 200
        replay.assert_complete()
