"""Resolve API session IDs against coordinator storage."""

from fastapi import HTTPException
from .base import Database
from .memory import Session


def resolve_session(database: Database, session_id: str) -> tuple[int, Session]:
    try:
        numeric_id = int(session_id)
        return numeric_id, database.get_session(numeric_id)
    except (KeyError, ValueError):
        raise HTTPException(404, "Unknown session") from None
