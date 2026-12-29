"""Reads the history of the session an integration test runs its agent in."""

import psycopg
from haas import Client


def wait_for_committed_history(
    haas: Client, history_changes: psycopg.Connection, session: int
) -> list[dict]:
    """Waits on `history_changes`, which listens on `agent_history_changed`, until `session`'s
    history ends in the agent's message and all of it is committed, and gives that history. A
    checkpoint during a turn commits what the agent has done so far
    (`crates/harness/harness/SPEC.md`), and an agent's message ends each turn of these tests, so
    this is the history after the running turn ended. `agent_history_changed` is also notified for
    every checkpoint that completes, so a notification for `session` is only a reason to read its
    history again."""
    for change in history_changes.notifies(timeout=60):
        if change.payload == str(session):
            history = haas.history(session)
            if (
                history
                and history[-1]["item"].get("role") == "assistant"
                and all(entry["committed"] for entry in history)
            ):
                return history

    raise TimeoutError(f"Session {session}'s turn hasn't ended after 60 seconds")


def history_items(history: list[dict]) -> list[dict]:
    """The items of `history`'s entries, oldest first, without their `id`s, which Codex picks."""
    return [
        {key: value for key, value in entry["item"].items() if key != "id"}
        for entry in history
    ]
