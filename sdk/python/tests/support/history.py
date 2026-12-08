"""Reads the history of the session an integration test runs its agent in."""

import psycopg
from haas import Client


def wait_for_committed_history(
    haas: Client, history_changes: psycopg.Connection, session: int
) -> list[dict]:
    """Waits on `history_changes`, which listens on `agent_history_changed`, until `session`'s
    history has entries and all of them are committed, and gives that history. The harness adds a
    turn's entries when the turn ends and commits them at the next checkpoint
    (`crates/harness/harness/SPEC.md`), so this is the history after the running turn ended. The
    channel is also notified for every checkpoint that completes, so a notification for `session`
    is only a reason to read its history again."""
    for change in history_changes.notifies(timeout=60):
        if change.payload == str(session):
            history = haas.history(session)
            if history and all(entry["committed"] for entry in history):
                return history

    raise TimeoutError(f"Session {session}'s history isn't committed after 60 seconds")


def history_items(history: list[dict]) -> list[dict]:
    """The items of `history`'s entries, oldest first, without their `id`s, which Codex picks."""
    return [
        {key: value for key, value in entry["item"].items() if key != "id"}
        for entry in history
    ]
