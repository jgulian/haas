import json
import threading

import psycopg


def test_a_session_restored_from_another_session_s_checkpoint_finishes_its_turn(
    haas, model, postgres
):
    model_asked = threading.Event()
    model_may_answer = threading.Event()

    def hold_the_answer(request):
        model_asked.set()
        model_may_answer.wait()

    model.before_answering = hold_the_answer
    config = {
        "model": "open-test-model",
        "model_url": model.url,
        "model_credentials": "test",
        "context_window": 272_000,
        "memory_gbs": 1,
        "cpus": 1,
        "disk_gbs": 1,
    }
    session = haas.create_session(**config)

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
        other_session = haas.create_session(**config, frozen=True)
        haas.restore(other_session, checkpoint, from_session=session)

        # Finish the thing in the other session
        next(
            change
            for change in history_changes.notifies(timeout=60)
            if change.payload == str(other_session)
        )

    history = haas.history(other_session)

    assert [turn["status"] for turn in history] == ["completed"]
    assert [
        {key: item[key] for key in ("type", "content", "text") if key in item}
        for item in history[0]["items"]
    ] == [
        {
            "type": "userMessage",
            "content": [{"type": "text", "text": "Say hello", "text_elements": []}],
        },
        {"type": "agentMessage", "text": "Hello!"},
    ]
