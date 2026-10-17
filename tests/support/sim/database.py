"""A stand-in for the harness manager, played directly on the SQLite file the real services
share. Each method does what the manager's own queries do, in one transaction, so a test can
run the real API and workspace service without a harness. Start at Database.

These restate how the services use the database, so they change when that does."""

import json
import sqlite3
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from .api import Row


class Database:
    """The SQLite file of a HaaS deployment.

    Assumptions: a real service has opened the file, which applies the schema.
    """

    def __init__(self, path: Path) -> None:
        self.path = path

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
