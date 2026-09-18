import pytest
from haas_benchmark.datasets import tool_calls


@pytest.mark.parametrize(
    "adapter,block_type,arg_key,tool,trace_key",
    [
        ("claude-code", "tool_use", "input", "Bash", "trace"),
        ("pi", "toolCall", "arguments", "bash", "traces"),
    ],
)
def test_native_formats_deduplicate_calls_and_ignore_results(
    adapter, block_type, arg_key, tool, trace_key
):
    event = {
        "message": {
            "role": "assistant",
            "content": [
                {"type": "text", "text": "bash is mentioned but not called"},
                {
                    "type": block_type,
                    "id": "call-1",
                    "name": tool,
                    arg_key: {"command": "ls -la"},
                },
                {
                    "type": block_type,
                    "id": "call-2",
                    "name": "read",
                    arg_key: {"path": "file"},
                },
            ],
        }
    }
    session = {
        "dataset_adapter": adapter,
        "harness": adapter,
        "session_id": "s1",
        trace_key: [
            event,
            event,
            {"message": {"role": "toolResult", "content": "ls -la"}},
        ],
    }
    calls = list(tool_calls(session))
    assert len(calls) == 2
    assert calls[0]["command"] == "ls -la"
    assert calls[0]["session_id"] == "s1"
    assert calls[0]["is_shell"]
    assert not calls[1]["is_shell"]


def test_pi_manifest_is_not_a_session():
    from haas_benchmark.datasets import is_pi_session

    assert is_pi_session({"traces": [{"type": "session", "id": "s1"}]})
    assert not is_pi_session({"traces": [{"session_id": "s1", "file": "s1.jsonl"}]})


def test_all_datasets_pipeline(tmp_path, monkeypatch):
    import json

    from haas_benchmark import cli

    requested = []

    def fake_fetch(destination, limit, name):
        requested.append((name, limit))
        destination.mkdir(parents=True, exist_ok=True)
        path = destination / f"{name}.jsonl"
        path.write_text(json.dumps({"id": name, "messages": []}) + "\n")
        return path

    monkeypatch.setattr(cli, "fetch", fake_fetch)
    report = tmp_path / "reports"
    result = cli.analyze_all(report, limit=3)
    assert requested == [(name, 3) for name in cli.DATASETS]
    assert set(result["datasets"]) == set(cli.DATASETS)
    assert not result["errors"]
    assert (report / "frequency/frequency.html").exists()
    assert all((report / name / "summary.json").exists() for name in cli.DATASETS)


def test_fetch_default_has_no_session_cap(tmp_path, monkeypatch):
    import json
    from types import SimpleNamespace

    from datasets import IterableDataset, config
    from haas_benchmark import datasets as adapters

    monkeypatch.setattr(config, "HF_DATASETS_CACHE", tmp_path / "cache")

    def rows():
        for index in range(105):
            yield {"id": str(index), "messages": []}

    monkeypatch.setattr(
        adapters,
        "HfApi",
        lambda: SimpleNamespace(
            dataset_info=lambda name: SimpleNamespace(sha="test-revision")
        ),
    )
    monkeypatch.setattr(
        adapters,
        "load_dataset",
        lambda *args, **kwargs: IterableDataset.from_generator(rows),
    )
    source = adapters.fetch(tmp_path)
    assert len(source.read_text().splitlines()) == 105
    manifest = json.loads((source.parent / "manifest.json").read_text())
    assert manifest["requested_sessions"] is None
    assert manifest["selection"] == "all sessions"
