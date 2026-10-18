"""A stand-in for the harness manager, played directly on the Postgres database the real
services share. Each method does what the manager's own queries do, in one transaction, so a test can
run the real API and workspace service without a harness. Start at Database.

These restate how the services use the database, so they change when that does."""

import json
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from typing import Any

import psycopg

from .api import Row


class Database:
    """The Postgres database of a HaaS deployment, at the URL `url`.

    Assumptions: a real service has opened the database, which applies the schema.
    """

    def __init__(self, url: str) -> None:
        self.url = url

    @contextmanager
    def _transaction(self) -> Iterator[psycopg.Cursor]:
        with psycopg.connect(self.url) as connection, connection.cursor() as cursor:
            yield cursor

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
                "metadata, next_event_id) VALUES (%s, %s, 'alive', %s, %s, 1) RETURNING id",
                (
                    workspace,
                    harness,
                    json.dumps(list(tools)),
                    json.dumps({"model": model}),
                ),
            )
            [(thread,)] = cursor.fetchall()
            return thread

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
                "UPDATE threads SET next_event_id = next_event_id + %s WHERE id = %s "
                "RETURNING next_event_id, workspace_id",
                (len(entries), thread),
            )
            [(end, workspace)] = cursor.fetchall()
            ids = []
            for event, (target, data) in enumerate(entries, end - len(entries)):
                kind = "log" if target is None else "request"
                cursor.execute(
                    "INSERT INTO thread_log (thread_id, event_id, type, target, event_data) "
                    "VALUES (%s, %s, %s, %s, %s)",
                    (thread, event, kind, target, json.dumps(data)),
                )
                if target == "workspace":
                    cursor.execute(
                        "UPDATE workspaces SET next_sequence_index = next_sequence_index + 1 "
                        "WHERE id = %s RETURNING next_sequence_index",
                        (workspace,),
                    )
                    [(next_sequence,)] = cursor.fetchall()
                    sequence = next_sequence - 1
                    cursor.execute(
                        "INSERT INTO workspace_events "
                        "(workspace_id, sequence_index, thread_id, request_event_id) "
                        "VALUES (%s, %s, %s, %s)",
                        (workspace, sequence, thread, event),
                    )
                ids.append(event)
            return ids

    # Reads.

    def log(self, thread: int) -> list[Row]:
        with self._transaction() as cursor:
            cursor.execute(
                "SELECT event_id, type, target, responds_to, event_data FROM thread_log "
                "WHERE thread_id = %s ORDER BY event_id",
                (thread,),
            )
            return [
                Row(event, kind, target, responds_to, json.loads(data))
                for event, kind, target, responds_to, data in cursor.fetchall()
            ]
