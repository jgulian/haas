import json
import threading

import psycopg


def test_a_session_restored_to_a_checkpoint_finishes_its_turn_the_same_way(
    haas, model, postgres
):
    model_asked = threading.Event()
    model_may_answer = threading.Event()

    def hold_the_answer(request):
        model_asked.set()
        model_may_answer.wait()

    model.before_answering = hold_the_answer
    session = haas.create_session(
        model="open-test-model",
        model_url=model.url,
        model_credentials="test",
        context_window=272_000,
        memory_gbs=1,
        cpus=1,
        disk_gbs=1,
    )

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
        next(
            change
            for change in history_changes.notifies(timeout=60)
            if change.payload == str(session)
        )
        history_before_restore = haas.history(session)

        # Restore
        haas.restore(session, checkpoint)

        # Finish the thing again
        next(
            change
            for change in history_changes.notifies(timeout=60)
            if change.payload == str(session)
        )
        history_after_restore = haas.history(session)

    # How long the turn took and when the model's answer came are measured, so they differ
    for history in (history_before_restore, history_after_restore):
        for turn in history:
            del turn["durationMs"]
            del turn["items"][-1]["startedAtMs"]
            del turn["items"][-1]["completedAtMs"]

    assert [turn["status"] for turn in history_before_restore] == ["completed"]
    assert history_after_restore == history_before_restore
