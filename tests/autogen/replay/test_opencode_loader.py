"""Loader validates export boundaries and preserves recorded tool data."""

import json
from pathlib import Path
import pytest
from src.replay import load_opencode, CallTool, ToolSuccess, Reasoning, Text


@pytest.mark.parametrize(
    "name,steps,tools",
    [
        ("part_one_non_interactive.json", 45, 65),
        ("part_two.json", 27, 44),
        ("part_three.json", 57, 92),
    ],
)
def test_real_exports(pytestconfig, name, steps, tools):
    path = pytestconfig.rootpath / "benchmark/usage_data/created" / name
    data = json.loads(path.read_text())
    recording = load_opencode(
        path,
        merge_incomplete_steps=name == "part_three.json",
        omit_tool_attachments=name == "part_three.json",
    )
    assert sum(map(len, recording.agents.values())) == steps
    assert recording.tool_count == tools
    calls = [
        p
        for ss in recording.agents.values()
        for s in ss
        for p in s.parts
        if isinstance(p, CallTool)
    ]
    recorded = [p for m in data["messages"] for p in m["parts"] if p["type"] == "tool"]
    assert [(p.name, p.arguments, p.result) for p in calls] == [
        (p["tool"], p["state"]["input"], ToolSuccess(p["state"]["output"]))
        for p in recorded
    ]
    assert any(
        isinstance(p, Reasoning)
        for ss in recording.agents.values()
        for s in ss
        for p in s.parts
    )
    assert any(
        sum(isinstance(p, CallTool) for p in s.parts) > 1
        and any(isinstance(p, Text) for p in s.parts)
        for ss in recording.agents.values()
        for s in ss
    )


def test_incomplete_export_requires_opt_in(pytestconfig):
    path = pytestconfig.rootpath / "benchmark/usage_data/created/part_three.json"
    with pytest.raises(ValueError, match="without recorded calls"):
        load_opencode(path)
    with pytest.raises(ValueError, match="attachments"):
        load_opencode(path, merge_incomplete_steps=True)
    assert (
        len(
            load_opencode(
                path, merge_incomplete_steps=True, omit_tool_attachments=True
            ).adjustments
        )
        == 20
    )


def test_interactive_export_is_rejected(pytestconfig):
    with pytest.raises(ValueError, match="one initial user"):
        load_opencode(
            pytestconfig.rootpath
            / "benchmark/usage_data/created/part_one_interactive.json"
        )


@pytest.mark.parametrize(
    "parts",
    [
        [{"type": "step-start"}, {"type": "step-finish", "reason": "tool-calls"}],
        [{"type": "step-start"}, {"type": "text", "text": "incomplete"}],
    ],
)
def test_unfinished_message_cannot_be_silently_dropped(tmp_path: Path, parts):
    path = tmp_path / "recording.json"
    path.write_text(
        json.dumps(
            {
                "messages": [
                    {
                        "info": {"role": "user"},
                        "parts": [{"type": "text", "text": "hello"}],
                    },
                    {
                        "info": {"role": "assistant", "agent": "build", "id": "m"},
                        "parts": parts,
                    },
                ]
            }
        )
    )
    with pytest.raises(ValueError, match="unfinished step"):
        load_opencode(path, merge_incomplete_steps=True)
