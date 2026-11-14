"""Fixtures for the integration tests: a Postgres database, haas running all of its services on it,
and a model server that answers from the requesting test's directory under `data`."""

import os
import uuid
from collections.abc import Iterator
from urllib.parse import urlsplit

import psycopg
import pytest
from haas import Client
from psycopg import sql
from support.haas_server import ROOT, run_haas
from support.model_server import ModelServer


@pytest.fixture
def postgres() -> Iterator[str]:
    """The URL of a new database on the Postgres server `HAAS_TEST_POSTGRES_URL` names, with
    `coordinator_schema.sql` and then `api_schema.sql` applied. It's dropped after the test."""
    server = os.environ["HAAS_TEST_POSTGRES_URL"]
    name = f"haas_test_{uuid.uuid4().hex}"
    with psycopg.connect(server, autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    database = urlsplit(server)._replace(path=f"/{name}").geturl()
    with psycopg.connect(database) as connection:
        for schema in ("coordinator_schema.sql", "api_schema.sql"):
            connection.execute((ROOT / "crates/control/sessions/src" / schema).read_bytes())

    yield database

    with psycopg.connect(server, autocommit=True) as admin:
        admin.execute(
            sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name))
        )


@pytest.fixture
def model(request: pytest.FixtureRequest) -> Iterator[ModelServer]:
    """A model server answering from `data/<test name without test_>` beside the requesting test."""
    test = request.function.__name__.removeprefix("test_")
    with ModelServer(request.path.parent / "data" / test) as server:
        yield server


@pytest.fixture
def haas(postgres: str) -> Iterator[Client]:
    """A client for haas running all of its services on `postgres`."""
    with run_haas(postgres) as client:
        yield client
