"""Plays the harness manager by writing thread log rows straight into the SQLite file."""

import json
import sqlite3
from pathlib import Path
from typing import Any


class FakeHarness:
    def __init__(self, database: Path) -> None:
        self._database = database

    def _connect(self) -> sqlite3.Connection:
        return sqlite3.connect(self._database, timeout=10)

    def write(
        self, thread_id: int, kind: str, data: Any, target: str | None = None
    ) -> int:
        """Appends a request or log row, as a harness commit would; returns its event ID."""
        with self._connect() as connection:
            (next_event_id,) = connection.execute(
                "UPDATE threads SET next_event_id = next_event_id + 1 WHERE id = ? "
                "RETURNING next_event_id",
                (thread_id,),
            ).fetchone()
            event_id = next_event_id - 1
            connection.execute(
                "INSERT INTO thread_log (thread_id, event_id, type, target, event_data) "
                "VALUES (?, ?, ?, ?, ?)",
                (thread_id, event_id, kind, target, json.dumps(data)),
            )
        return event_id

    def request_model(self, thread_id: int, body: dict[str, Any]) -> int:
        return self.write(
            thread_id, "request", {"type": "model", "body": body}, "model"
        )

    def request_tool(
        self, thread_id: int, name: str, arguments: Any, target: str = "client"
    ) -> int:
        data = {
            "type": "tool",
            "name": name,
            "arguments": arguments,
            "executor": target,
        }
        return self.write(thread_id, "request", data, target)

    def response_to(self, thread_id: int, request_id: int) -> Any:
        """The data of the response answering a request, or None."""
        with self._connect() as connection:
            row = connection.execute(
                "SELECT event_data FROM thread_log WHERE thread_id = ? AND responds_to = ?",
                (thread_id, request_id),
            ).fetchone()
        return None if row is None else json.loads(row[0])

    def rollback(self, thread_id: int, first: int) -> int:
        """Deletes `first` and every later event, then appends the rollback marker, as
        WorkspaceLease::rollback does; returns the marker's event ID."""
        with self._connect() as connection:
            connection.execute(
                "DELETE FROM thread_log WHERE thread_id = ? AND event_id >= ?",
                (thread_id, first),
            )
            (next_event_id,) = connection.execute(
                "UPDATE threads SET next_event_id = next_event_id + 1 WHERE id = ? "
                "RETURNING next_event_id",
                (thread_id,),
            ).fetchone()
            marker = next_event_id - 1
            connection.execute(
                "INSERT INTO thread_log (thread_id, event_id, type, event_data) "
                "VALUES (?, ?, 'rollback', ?)",
                (thread_id, marker, json.dumps({"from": first, "through": marker - 1})),
            )
        return marker
