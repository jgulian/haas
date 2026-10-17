"""Helpers the SDK tests share: running a scenario, a new thread, the turn events a harness
logs, and an archive's files. Start at `run`."""

import asyncio
import tarfile
from collections.abc import Callable, Coroutine
from pathlib import Path
from typing import Any, TypeVar

T = TypeVar("T")


def run(scenario: Callable[[], Coroutine[Any, Any, T]]) -> T:
    return asyncio.run(scenario())


async def new_thread(haas: Any, tools: Any = ()) -> tuple[Any, Any]:
    """A thread on a new workspace, and that workspace."""
    workspace = await haas.create_workspace()
    thread = await workspace.create_thread(model="gpt-5", tools=tools)
    return workspace, thread


def started() -> dict[str, Any]:
    return {"type": "turn_started"}


def finished(outcome: str = "completed", **fields: Any) -> dict[str, Any]:
    return {"type": "turn_finished", "outcome": {"type": outcome, **fields}}


def content(
    text: str, kind: str = "text", part_id: str | None = None
) -> dict[str, Any]:
    return {
        "type": "content",
        "message_id": "m",
        "part_id": text if part_id is None else part_id,
        "kind": kind,
        "text": text,
    }


def archive_files(archive: Path) -> list[str]:
    """The regular files in a tarball, sorted."""
    with tarfile.open(archive) as tarball:
        return sorted(member.name for member in tarball.getmembers() if member.isfile())
