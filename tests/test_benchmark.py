"""Replay the three single-turn benchmark exports through real OpenCode.

Run: uv run pytest tests/test_benchmark.py -v
The tool plugin is configured from the recording; no real tools or MCP services run.
"""

import asyncio
from pathlib import Path
import pytest
from pydantic import HttpUrl
from src.replay import Recording, Step, Text, load_opencode
from src.sdk import Client, MockOptions
from tests.environment import HaasEnvironment


@pytest.fixture(
    params=[
        "part_one_non_interactive.json",
        "part_two.json",
        "part_three.json",
    ]
)
def recording(request: pytest.FixtureRequest, pytestconfig: pytest.Config) -> Recording:
    path = pytestconfig.rootpath / "benchmark/usage_data/created" / request.param
    # Part three needs explicit normalization: two incomplete steps and 18 images.
    loaded = load_opencode(
        path,
        merge_incomplete_steps=request.param == "part_three.json",
        omit_tool_attachments=request.param == "part_three.json",
    )
    assert sum("merged" in item for item in loaded.adjustments) == (
        2 if request.param == "part_three.json" else 0
    )
    assert sum("omitted" in item for item in loaded.adjustments) == (
        18 if request.param == "part_three.json" else 0
    )
    for adjustment in loaded.adjustments:
        print(f"Recording adjustment: {adjustment}")
    return loaded


@pytest.fixture
def harness_plugin(
    recording: Recording, tmp_path: Path, pytestconfig: pytest.Config
) -> Path:
    return recording.write_plugin(
        tmp_path / "replay-plugin.js",
        pytestconfig.rootpath / ".haas/build/plugin.js",
    )


@pytest.mark.anyio
async def test_benchmark_replay(
    haas_environment: HaasEnvironment, recording: Recording
):
    mock = haas_environment.mock_llm
    async with asyncio.timeout(300):
        async with Client(haas_environment.coordinator_url).session(
            model="replay-main",
            executor=MockOptions(address=HttpUrl(mock.url)),
        ) as session:
            replay = mock.add_session(
                session.id,
                {
                    **recording.agents,
                    # Auxiliary generation is absent from the export, so supply a fixture.
                    "title": [Step(parts=[Text(text="Benchmark replay")])],
                },
            )
            await session.send_message(recording.prompt)
            text_parts: dict[str, str] = {}
            async for event in session.listen():
                if event.type == "message.part.updated":
                    part = event.data.get("part", {})
                    if part.get("type") == "text":
                        text_parts[part["id"]] = part.get("text", "")
                if event.type == "turn.done":
                    break
            replay.assert_complete()
            assert len(replay.tool_requests) == recording.tool_count
            assert recording.final_text in "".join(text_parts.values())
            assert (
                len(replay.requests)
                == sum(len(steps) for steps in recording.agents.values()) + 1
            )
    assert haas_environment.database.sessions == {}
