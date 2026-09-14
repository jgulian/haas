"""Fast checks for replay matching and HTTP behavior; no harness needed."""

import json
import pytest
from fastapi.testclient import TestClient
from src.replay import Text, Step, MockLLM
from src.replay.api import create_app


def test_sessions_and_explicit_auxiliary_scripts_progress_independently():
    mock = MockLLM()
    first = mock.add_session(
        "1",
        {
            "build": [
                Step(parts=[Text(text="Hello back")]),
                Step(parts=[Text(text="Another response")]),
            ],
            "title": [Step(parts=[Text(text="Greeting")])],
        },
    )
    second = mock.add_session(
        "2", {"build": [Step(parts=[Text(text="Different session")])]}
    )
    with TestClient(create_app(mock)) as client:
        for session_id, agent, prompt, expected in [
            ("1", "title", "Make a title", "Greeting"),
            ("2", "build", "Hello", "Different session"),
            ("1", "build", "Hello there", "Hello back"),
            ("1", "build", "Next please", "Another response"),
        ]:
            response = client.post(
                "/v1/chat/completions",
                headers={"X-HaaS-Agent": agent, "X-HaaS-Session-ID": session_id},
                json={
                    "model": "same-model",
                    "messages": [{"role": "user", "content": prompt}],
                    "stream": True,
                },
            )
            assert response.status_code == 200
            assert response.text.endswith("data: [DONE]\n\n")
            chunks = [
                json.loads(line[6:])
                for line in response.text.splitlines()
                if line.startswith("data: {")
            ]
            assert (
                "".join(c["choices"][0]["delta"].get("content", "") for c in chunks)
                == expected
            )
            assert chunks[-1]["choices"][0]["finish_reason"] == "stop"
    first.assert_complete()
    second.assert_complete()
    assert first.progress.completed == 3
    assert second.progress.completed == 1


def test_mismatch_fails_only_that_session_and_does_not_consume_next_step():
    mock = MockLLM()
    failed = mock.add_session("bad", {"build": [Step(parts=[Text(text="answer")])]})
    other = mock.add_session("good", {"build": [Step(parts=[Text(text="success")])]})
    with TestClient(create_app(mock)) as client:
        response = client.post(
            "/v1/chat/completions",
            headers={"X-HaaS-Agent": "unexpected", "X-HaaS-Session-ID": "bad"},
            json={
                "model": "unexpected",
                "messages": [{"role": "user", "content": "wrong"}],
            },
        )
        assert response.status_code == 409
        assert "No remaining completion" in response.json()["detail"]
        assert failed.progress.remaining == 1
        assert len(failed.progress.errors) == 1
        with pytest.raises(AssertionError):
            failed.assert_complete()
        response = client.post(
            "/v1/chat/completions",
            headers={"X-HaaS-Agent": "build", "X-HaaS-Session-ID": "good"},
            json={
                "model": "main",
                "messages": [
                    {"role": "user", "content": [{"type": "text", "text": "ok"}]}
                ],
            },
        )
        assert response.json()["choices"][0]["message"]["content"] == "success"
    other.assert_complete()


def test_missing_identity_and_unexpected_calls_are_explicit_errors():
    mock = MockLLM()
    replay = mock.add_session("1", {"build": [Step(parts=[Text(text="answer")])]})
    with TestClient(create_app(mock)) as client:
        for headers, status in (
            ({}, 422),
            ({"X-HaaS-Session-ID": "1"}, 422),
            ({"X-HaaS-Agent": "build", "X-HaaS-Session-ID": "missing"}, 404),
        ):
            assert (
                client.post(
                    "/v1/chat/completions",
                    headers=headers,
                    json={"model": "main", "messages": []},
                ).status_code
                == status
            )
        assert replay.requests == []
        response = client.post(
            "/v1/chat/completions",
            headers={"X-HaaS-Agent": "unexpected", "X-HaaS-Session-ID": "1"},
            json={"model": "unexpected", "messages": []},
        )
        assert response.status_code == 409
        assert "No remaining completion" in response.json()["detail"]
        assert replay.progress.remaining == 1
