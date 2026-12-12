import json

import psycopg
from support.history import history_items, wait_for_committed_history
from support.session import start_session


def test_a_checkpoint_restored_into_a_new_session_shows_its_history(
    haas, model, postgres
):
    session = start_session(haas, model)

    with (
        psycopg.connect(postgres, autocommit=True) as history_changes,
        psycopg.connect(postgres, autocommit=True) as checkpoint_events,
    ):
        history_changes.execute("LISTEN agent_history_changed")

        # Answer a message
        haas.send_message(session, "Say hello")
        wait_for_committed_history(haas, history_changes, session)

        # Checkpoint, frozen so the session leaves the workers to the new one
        checkpoint_events.execute("LISTEN checkpoint")
        checkpoint = haas.checkpoint(session, frozen=True)
        next(
            event
            for event in checkpoint_events.notifies(timeout=60)
            if json.loads(event.payload).get("BarrierRelease", {}).get("session")
            == session
        )

        # Restore the checkpoint into a new session
        new_session = haas.create_session()
        haas.restore(new_session, checkpoint)
        haas.unfreeze(new_session)

        history = wait_for_committed_history(haas, history_changes, new_session)

    assert history_items(history) == [
        {
            "type": "message",
            "role": "user",
            "content": [{"type": "input_text", "text": "Say hello"}],
        },
        {
            "type": "message",
            "role": "assistant",
            "content": [{"type": "output_text", "text": "Hello!", "annotations": []}],
            "status": "completed",
        },
    ]
