"""Reviewable LLM-only replay through real HaaS APIs and OpenCode.

Run: uv run pytest tests/autogen/replay/test_llm_end_to_end.py -v
Requires the existing `bun run setup` artifacts; makes no paid model calls.
"""

from concurrent.futures import ThreadPoolExecutor
import json
import requests
from src.replay import Text, Step
from tests.environment import HaasEnvironment


def test_two_sessions_replay_independently_on_one_mock_server(
    haas_environment: HaasEnvironment,
):
    # Each HaaS session gets its own script on the SAME mock listener.
    scenarios = []
    for color in ("blue", "green"):
        created = requests.post(
            f"{haas_environment.coordinator_url}/sessions",
            json={
                "model": "replay-main",
                "small_model": "replay-title",
            },
            timeout=30,
        )
        created.raise_for_status()
        session_id = created.json()["session_id"]
        prompt = f"Reply with exactly {color}. Do not use tools."
        replay = haas_environment.mock_llm.add_session(
            session_id,
            {
                "build": [Step(parts=[Text(text=color)])],
                "title": [Step(parts=[Text(text=f"Reply {color}")])],
            },
        )
        scenarios.append((session_id, prompt, color, replay))

    def send(scenario):
        session_id, prompt, _, _ = scenario
        submitted = requests.post(
            f"{haas_environment.coordinator_url}/sessions/{session_id}/messages",
            json={"message": prompt},
            timeout=60,
        )
        submitted.raise_for_status()
        with requests.get(
            f"{haas_environment.coordinator_url}/sessions/{session_id}/events",
            stream=True,
            timeout=60,
        ) as response:
            response.raise_for_status()
            events = []
            for line in response.iter_lines():
                if line.startswith(b"data: "):
                    event = json.loads(line[6:])
                    events.append(event)
                    if event["type"] in ("turn.done", "error"):
                        return events
            raise AssertionError("Missing turn completion")

    # Concurrent requests must consume the correct script and preserve SSE.
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(send, scenarios))
    for (session_id, _, color, replay), events in zip(scenarios, results):
        assert events[-1]["type"] == "turn.done", events
        assert all(event["session_id"] == session_id for event in events)
        assert not any(event["type"] == "error" for event in events), events
        text = "".join(
            event["data"].get("delta", "")
            for event in events
            if event["type"] == "message.part.delta"
        )
        assert text == color
        replay.assert_complete()
        assert replay.progress.completed == 2
        assert len(replay.requests) == 2

        deleted = requests.delete(
            f"{haas_environment.coordinator_url}/sessions/{session_id}", timeout=30
        )
        assert deleted.status_code == 204
    assert haas_environment.database.sessions == {}
    assert list(haas_environment.workspaces_dir.iterdir()) == []
