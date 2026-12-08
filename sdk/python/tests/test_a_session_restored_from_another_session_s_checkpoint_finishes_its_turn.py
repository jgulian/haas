import json
import threading

import psycopg
from support.history import history_items, wait_for_committed_history
from support.session import start_session


def test_a_session_restored_from_another_session_s_checkpoint_finishes_its_turn(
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

            # Checkpoint, frozen so the session leaves the workers to the other session
            checkpoint = haas.checkpoint(session, frozen=True)
            next(
                event
                for event in checkpoint_events.notifies(timeout=60)
                if json.loads(event.payload).get("BarrierRelease", {}).get("session")
                == session
            )
        finally:
            model_may_answer.set()

        # Restore the checkpoint into another session
        other_session = haas.create_session()
        haas.restore(other_session, checkpoint, from_session=session)
        haas.unfreeze(other_session)

        # Finish the thing in the other session
        history = wait_for_committed_history(haas, history_changes, other_session)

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
