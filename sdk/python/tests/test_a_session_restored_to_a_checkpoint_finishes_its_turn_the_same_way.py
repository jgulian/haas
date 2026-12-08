import json
import threading

import psycopg
from support.history import history_items, wait_for_committed_history
from support.session import start_session


def test_a_session_restored_to_a_checkpoint_finishes_its_turn_the_same_way(
    haas, model, postgres
):
    model_asked = threading.Event()
    model_may_answer = threading.Event()

    def hold_the_answer(request):
        model_asked.set()
        model_may_answer.wait()

    model.before_answering = hold_the_answer
    session = start_session(haas, model)

    with (
        psycopg.connect(postgres, autocommit=True) as history_changes,
        psycopg.connect(postgres, autocommit=True) as checkpoint_events,
    ):
        history_changes.execute("LISTEN agent_history_changed")

        try:
            # Do the thing: start a turn, and hold it at its model call
            haas.send_message(session, "Say hello")
            assert model_asked.wait(timeout=60)
            checkpoint_events.execute("LISTEN checkpoint")

            # Checkpoint
            checkpoint = haas.checkpoint(session)
            next(
                event
                for event in checkpoint_events.notifies(timeout=60)
                if json.loads(event.payload).get("BarrierRelease", {}).get("session")
                == session
            )
        finally:
            model_may_answer.set()

        # Finish the thing
        history_before_restore = wait_for_committed_history(
            haas, history_changes, session
        )

        # Restore
        haas.freeze(session)
        haas.restore(session, checkpoint)
        haas.unfreeze(session)

        # Finish the thing again
        history_after_restore = wait_for_committed_history(
            haas, history_changes, session
        )

    assert history_items(history_before_restore) == [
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
    assert history_items(history_after_restore) == history_items(history_before_restore)
