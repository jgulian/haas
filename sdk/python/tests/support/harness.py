"""Plays the harness manager by writing thread log rows straight into the SQLite file."""

import dataclasses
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
        data = {"type": target, "name": name, "arguments": arguments}
        return self.write(thread_id, "request", data, target)

    def response_to(self, thread_id: int, request_id: int) -> Any:
        """The data of the response answering a request, or None."""
        with self._connect() as connection:
            row = connection.execute(
                "SELECT event_data FROM thread_log WHERE thread_id = ? AND responds_to = ?",
                (thread_id, request_id),
            ).fetchone()
        return None if row is None else json.loads(row[0])

    def workspace_requests(self, thread_id: int) -> list[tuple[int, Any, str]]:
        """Each unanswered workspace request: its event ID, data and issuer."""
        with self._connect() as connection:
            rows = connection.execute(
                "SELECT q.event_id, q.event_data, q.issuer FROM thread_log q "
                "WHERE q.thread_id = ? AND q.type = 'request' AND q.target = 'workspace' "
                "AND NOT EXISTS (SELECT 1 FROM thread_log r "
                "WHERE r.thread_id = q.thread_id AND r.responds_to = q.event_id) "
                "ORDER BY q.event_id",
                (thread_id,),
            ).fetchall()
        return [(event_id, json.loads(data), issuer) for event_id, data, issuer in rows]

    def answer_workspace(
        self, thread_id: int, request_id: int, result: Any, total_ms: int = 0
    ) -> int:
        """Answers a workspace request as the workspace service does, the answer taking the
        request's issuer, with the thread's command time at `total_ms`; returns the answer's
        event ID."""
        with self._connect() as connection:
            (next_event_id,) = connection.execute(
                "UPDATE threads SET next_event_id = next_event_id + 1 WHERE id = ? "
                "RETURNING next_event_id",
                (thread_id,),
            ).fetchone()
            event_id = next_event_id - 1
            connection.execute(
                "INSERT INTO thread_log "
                "(thread_id, event_id, type, responds_to, event_data, issuer) "
                "SELECT ?, ?, 'response', ?, ?, issuer FROM thread_log "
                "WHERE thread_id = ? AND event_id = ?",
                (
                    thread_id,
                    event_id,
                    request_id,
                    json.dumps(
                        {
                            "type": "workspace",
                            "result": result,
                            "command_time": {"step_ms": 0, "total_ms": total_ms},
                        }
                    ),
                    thread_id,
                    request_id,
                ),
            )
        return event_id

    def hold(self, thread_id: int) -> None:
        """Leases the thread as a harness running a step does."""
        with self._connect() as connection:
            connection.execute(
                "UPDATE threads SET lease_owner = 'harness', lease_expiration = ? "
                "WHERE id = ?",
                (2**62, thread_id),
            )

    def set_vm_usage(self, workspace_id: int, usage: Any) -> None:
        """Records the workspace VM's usage, as the workspace service does with each answer."""
        with self._connect() as connection:
            connection.execute(
                "UPDATE workspaces SET vm_usage = ? WHERE id = ?",
                (json.dumps(dataclasses.asdict(usage)), workspace_id),
            )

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
                (thread_id, marker, json.dumps({"from": first})),
            )
        return marker
