"""Stand-ins for HaaS's services, played directly on the SQLite file the real services share.
Each method does what one service's own queries do, in one transaction, so a test can run one
real service and mock the others. Start at Database.

These restate how the services use the database, so they change when that does."""

import asyncio
import json
import sqlite3
import time
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from .api import Row

# A new workspace's VM usage: every measure of the API's `VmUsage` at zero.
NO_USAGE = json.dumps(
    dict.fromkeys(
        json.loads((Path(__file__).parents[2] / "fixtures/openapi.json").read_text())[
            "components"
        ]["schemas"]["VmUsage"]["properties"],
        0,
    )
)

# A new workspace's devices when its creator names none, as `DeviceConfig` stores them: the
# default size, no GPU, and a network policy that admits every connection.
DEFAULT_DEVICE_CONFIG = json.dumps(
    {
        "resources": {"cpus": 1, "memory_mib": 4096},
        "gpu": None,
        "capabilities": {"network": {"allow": None, "deny": []}},
    }
)


class Database:
    """The SQLite file of a HaaS deployment.

    Assumptions: a real service has opened the file, which applies the schema.
    """

    def __init__(self, path: Path) -> None:
        self.path = path

    async def wait_for_schema(self) -> None:
        """Waits until a real service has created the tables."""
        while True:
            if self.path.exists():
                with self._transaction() as cursor:
                    cursor.execute(
                        "SELECT 1 FROM sqlite_master WHERE name = 'workspace_events'"
                    )
                    if cursor.fetchone():
                        return
            await asyncio.sleep(0.1)

    @contextmanager
    def _transaction(self) -> Iterator[sqlite3.Cursor]:
        connection = sqlite3.connect(self.path, timeout=30, isolation_level=None)
        try:
            cursor = connection.cursor()
            cursor.execute("BEGIN IMMEDIATE")
            yield cursor
            cursor.execute("COMMIT")
        except BaseException:
            connection.rollback()
            raise
        finally:
            connection.close()

    # The API's part.

    def create_workspace(self, consistency: dict[str, bool] | None = None) -> int:
        consistency = consistency or {}
        with self._transaction() as cursor:
            cursor.execute(
                "INSERT INTO workspaces (state, device_config, model_consistency, "
                "external_tool_consistency, workspace_consistency, vm_usage) "
                "VALUES ('requested', ?, ?, ?, ?, ?) RETURNING id",
                (
                    DEFAULT_DEVICE_CONFIG,
                    *(
                        int(consistency.get(kind, False))
                        for kind in ("model", "external_tool", "workspace")
                    ),
                    NO_USAGE,
                ),
            )
            return cursor.fetchone()[0]

    def create_thread(
        self,
        workspace: int,
        *,
        harness: str,
        model: str,
        tools: Iterable[dict[str, Any]] = (),
    ) -> int:
        with self._transaction() as cursor:
            cursor.execute(
                "INSERT INTO threads (workspace_id, harness, state, available_tools, "
                "metadata, next_event_id) VALUES (?, ?, 'alive', ?, ?, 1) RETURNING id",
                (
                    workspace,
                    harness,
                    json.dumps(list(tools)),
                    json.dumps({"model": model}),
                ),
            )
            return cursor.fetchone()[0]

    def append(self, thread: int, data: Any, responds_to: int | None = None) -> int:
        """Appends a response: a user message, or the answer to request `responds_to`."""
        with self._transaction() as cursor:
            cursor.execute(
                "UPDATE threads SET next_event_id = next_event_id + 1 WHERE id = ? "
                "RETURNING next_event_id",
                (thread,),
            )
            event = cursor.fetchone()[0] - 1
            cursor.execute(
                "INSERT INTO thread_log (thread_id, event_id, type, responds_to, event_data) "
                "VALUES (?, ?, 'response', ?, ?)",
                (thread, event, responds_to, json.dumps(data)),
            )
            return event

    # The harness manager's part.

    def commit(
        self, thread: int, entries: Iterable[tuple[str | None, Any]]
    ) -> list[int]:
        """Writes the harness's entries, each a request's (target, data) or a log's
        (None, data), and queues each workspace request on the thread's workspace. Unlike the
        real harness manager, it holds no lease."""
        entries = list(entries)
        with self._transaction() as cursor:
            cursor.execute(
                "UPDATE threads SET next_event_id = next_event_id + ? WHERE id = ? "
                "RETURNING next_event_id, workspace_id",
                (len(entries), thread),
            )
            end, workspace = cursor.fetchone()
            ids = []
            for event, (target, data) in enumerate(entries, end - len(entries)):
                kind = "log" if target is None else "request"
                cursor.execute(
                    "INSERT INTO thread_log (thread_id, event_id, type, target, event_data) "
                    "VALUES (?, ?, ?, ?, ?)",
                    (thread, event, kind, target, json.dumps(data)),
                )
                if target == "workspace":
                    cursor.execute(
                        "UPDATE workspaces SET next_sequence_index = next_sequence_index + 1 "
                        "WHERE id = ? RETURNING next_sequence_index",
                        (workspace,),
                    )
                    sequence = cursor.fetchone()[0] - 1
                    cursor.execute(
                        "INSERT INTO workspace_events "
                        "(workspace_id, sequence_index, thread_id, request_event_id) "
                        "VALUES (?, ?, ?, ?)",
                        (workspace, sequence, thread, event),
                    )
                ids.append(event)
            return ids

    # Reads.

    def log(self, thread: int) -> list[Row]:
        with self._transaction() as cursor:
            cursor.execute(
                "SELECT event_id, type, target, responds_to, event_data FROM thread_log "
                "WHERE thread_id = ? ORDER BY event_id",
                (thread,),
            )
            return [
                Row(event, kind, target, responds_to, json.loads(data))
                for event, kind, target, responds_to, data in cursor.fetchall()
            ]

    async def next_request(self, thread: int, targets: Iterable[str]) -> Row:
        """Waits for the thread's oldest unanswered request to one of `targets`."""
        targets = set(targets)
        while True:
            rows = self.log(thread)
            answered = {row.responds_to for row in rows}
            for row in rows:
                if (
                    row.type == "request"
                    and row.target in targets
                    and row.event_id not in answered
                ):
                    return row
            await asyncio.sleep(0.1)

    async def answer(self, thread: int, targets: Iterable[str], data: Any) -> Row:
        """Waits for the next request to one of `targets`, answers it with `data`, and
        returns the request."""
        request = await self.next_request(thread, targets)
        self.append(thread, data, responds_to=request.event_id)
        return request


def metadata() -> dict[str, Any]:
    """A mocked workspace's answer to the metadata request."""
    return workspace_answer(
        {"metadata": {"directory": "/workspace", "git_root": None, "platform": "linux"}}
    )


def clock() -> dict[str, Any]:
    """A mocked workspace's answer to the clock request: this machine's time."""
    return workspace_answer({"clock": int(time.time() * 1000)})


def workspace_answer(result: dict[str, Any]) -> dict[str, Any]:
    """A mocked workspace's answer carrying `result`, after commands that took no time."""
    return {
        "type": "workspace",
        "result": result,
        "command_time": {"step_ms": 0, "total_ms": 0},
    }
