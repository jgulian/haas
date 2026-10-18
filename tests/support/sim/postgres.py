"""A fresh Postgres database for one test or one run, on the server HAAS_TEST_POSTGRES_URL
names, as `tests/support/postgres.rs` makes for the Rust tests. Start at ScratchDatabase."""

import itertools
import os
from types import TracebackType
from typing import LiteralString

import psycopg
from psycopg import sql

# Numbers this process's databases, which the process ID keeps apart from other processes'.
_NEXT = itertools.count()


class ScratchDatabase:
    """An empty database, created on entry and dropped with its open connections on exit.

    Assumptions: HAAS_TEST_POSTGRES_URL names a Postgres server (for example
    `postgres://postgres@127.0.0.1:5432/postgres`) whose user can create databases.
    """

    def __init__(self) -> None:
        self._server = os.environ["HAAS_TEST_POSTGRES_URL"]
        self._name = f"haas_test_{os.getpid()}_{next(_NEXT)}"
        base, _ = self._server.rsplit("/", 1)
        # The URL of the database, on the same server and as the same user.
        self.url = f"{base}/{self._name}"

    def _admin(self, statement: LiteralString) -> None:
        """Runs `statement` on the server, with `{}` standing for this database's name."""
        with psycopg.connect(self._server, autocommit=True) as connection:
            connection.execute(sql.SQL(statement).format(sql.Identifier(self._name)))

    def __enter__(self) -> str:
        self._admin("CREATE DATABASE {}")
        return self.url

    def __exit__(
        self,
        kind: type[BaseException] | None,
        error: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self._admin("DROP DATABASE {} WITH (FORCE)")
