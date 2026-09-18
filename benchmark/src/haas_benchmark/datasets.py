"""Dataset adapters; keep downloaded bytes separate from derived records."""

import hashlib
import json
from pathlib import Path

from datasets import IterableDataset, load_dataset
from huggingface_hub import HfApi

DATASETS = {
    "share-codex": "nmuendler/share-codex",
    "claude-code": "trace-commons/agent-traces",
    "pi": "badlogicgames/pi-diff-review",
}
SHELL_TOOLS = {"exec_command", "shell_command", "shell", "Bash", "bash"}


def is_pi_session(row: dict) -> bool:
    return any(event.get("type") == "session" for event in row.get("traces", []))


def fetch(
    destination: Path, limit: int | None = None, dataset_name: str = "share-codex"
) -> Path:
    if limit is not None and limit < 1:
        raise ValueError("limit must be positive")

    repository = DATASETS[dataset_name]
    info = HfApi().dataset_info(repository)
    revision = info.sha
    if revision is None:
        raise ValueError("Hugging Face did not return a dataset revision")

    directory = (
        destination
        / dataset_name
        / revision
        / ("all" if limit is None else f"first-{limit}")
    )
    directory.mkdir(parents=True, exist_ok=True)
    target = directory / "sessions.jsonl"
    if target.exists():
        raise FileExistsError(f"Sample already exists: {target}; use analyze on it")

    url = f"https://huggingface.co/datasets/{repository}/tree/{revision}"
    temporary = directory / "sessions.jsonl.partial"
    digest = hashlib.sha256()
    count = 0

    data_files = {
        "share-codex": "train.jsonl",
        "claude-code": "data/*.parquet",
        "pi": None,
    }[dataset_name]
    dataset = load_dataset(
        repository,
        data_files=data_files,
        split="train",
        revision=revision,
        streaming=True,
        cache_dir=str(destination / ".cache"),
    )
    if not isinstance(dataset, IterableDataset):
        raise TypeError("Expected a streaming dataset")
    if dataset_name == "pi":
        # The trace loader also exposes manifest.jsonl as a row; it is an index,
        # not a session. Filter before limiting so it cannot consume a sample slot.
        dataset = dataset.filter(is_pi_session)
    rows = dataset if limit is None else dataset.take(limit)

    try:
        with temporary.open("wb") as output:
            for row in rows:
                row = {**row, "dataset_adapter": dataset_name}
                line = (json.dumps(row, ensure_ascii=False) + "\n").encode("utf-8")
                output.write(line)
                digest.update(line)
                count += 1
        temporary.replace(target)
    finally:
        temporary.unlink(missing_ok=True)

    (directory / "manifest.json").write_text(
        json.dumps(
            {
                "dataset": repository,
                "adapter": dataset_name,
                "revision": revision,
                "url": url,
                "selection": "all sessions"
                if limit is None
                else "first N rows in source order (not a random sample)",
                "requested_sessions": limit,
                "sessions": count,
                "sha256": digest.hexdigest(),
                "serialization": "JSONL exported from Hugging Face datasets rows; not original source bytes",
            },
            indent=2,
        )
        + "\n"
    )
    return target


def sessions(path: Path):
    with path.open() as source:
        for line in source:
            yield json.loads(line)


def native_calls(session):
    adapter = session["dataset_adapter"]
    seen = set()
    for index, event in enumerate(session.get("trace", session.get("traces", []))):
        if isinstance(event, str):
            event = json.loads(event)
        message = event.get("message", {})
        if message.get("role") != "assistant":
            continue
        content = message.get("content", [])
        if not isinstance(content, list):
            continue

        for block in content:
            expected = "tool_use" if adapter == "claude-code" else "toolCall"
            if block.get("type") != expected:
                continue
            call_id = block.get("id")
            # Repeated native event snapshots should not double count a tool call.
            if call_id is not None and call_id in seen:
                continue
            if call_id is not None:
                seen.add(call_id)
            yield (
                index,
                {
                    "id": call_id,
                    "function": {
                        "name": block.get("name", "unknown"),
                        "arguments": block.get(
                            "input" if adapter == "claude-code" else "arguments", {}
                        ),
                    },
                },
            )


def session_calls(session):
    if session.get("dataset_adapter") in {"claude-code", "pi"}:
        yield from native_calls(session)
        return

    for index, message in enumerate(session.get("messages", [])):
        for call in message.get("tool_calls") or []:
            yield index, call


def tool_calls(session):
    for message_index, call in session_calls(session):
        function = call.get("function", call)
        name = function.get("name", "unknown")
        args = function.get("arguments", {})
        error = None

        if isinstance(args, str):
            try:
                args = json.loads(args)
            except ValueError:
                error = "invalid tool arguments JSON"
        if not isinstance(args, dict):
            args = {}
            error = error or "tool arguments are not an object"

        command = args.get("cmd", args.get("command"))
        yield {
            "session_id": session.get("id", session.get("session_id")),
            "harness": session.get(
                "harness", session.get("metadata", {}).get("agent", "unknown")
            ),
            "message_index": message_index,
            "call_id": call.get("id"),
            "tool": name,
            "arguments_error": error,
            "command": command,
            "shell": args.get("shell"),
            "is_shell": name in SHELL_TOOLS,
        }
