"""Dataset adapters; keep downloaded bytes separate from derived records."""

import hashlib
import json
from pathlib import Path

from datasets import IterableDataset, load_dataset
from huggingface_hub import HfApi

DATASET = "nmuendler/share-codex"
SHELL_TOOLS = {"exec_command", "shell_command", "shell", "Bash", "bash"}


def fetch(destination: Path, limit: int = 100) -> Path:
    if limit < 1:
        raise ValueError("limit must be positive")

    revision = HfApi().dataset_info(DATASET).sha
    if revision is None:
        raise ValueError("Hugging Face did not return a dataset revision")

    directory = destination / "share-codex" / revision / f"first-{limit}"
    directory.mkdir(parents=True, exist_ok=True)
    target = directory / "sessions.jsonl"
    if target.exists():
        raise FileExistsError(f"Sample already exists: {target}; use analyze on it")

    url = f"https://huggingface.co/datasets/{DATASET}/resolve/{revision}/train.jsonl"
    temporary = directory / "sessions.jsonl.partial"
    digest = hashlib.sha256()
    count = 0

    dataset = load_dataset(
        DATASET,
        data_files="train.jsonl",
        split="train",
        revision=revision,
        streaming=True,
        cache_dir=str(destination / ".cache"),
    )
    if not isinstance(dataset, IterableDataset):
        raise TypeError("Expected a streaming dataset")

    try:
        with temporary.open("wb") as output:
            for row in dataset.take(limit):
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
                "dataset": DATASET,
                "revision": revision,
                "url": url,
                "selection": "first N rows in source order (not a random sample)",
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


def tool_calls(session):
    for message_index, message in enumerate(session.get("messages", [])):
        for call in message.get("tool_calls") or []:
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
                "session_id": session.get("id"),
                "message_index": message_index,
                "call_id": call.get("id"),
                "tool": name,
                "arguments_error": error,
                "command": command,
                "shell": args.get("shell"),
                "is_shell": name in SHELL_TOOLS,
            }
