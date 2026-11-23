import json
import threading

import psycopg


def test_a_command_running_at_a_checkpoint_finishes_the_same_way_after_a_restore(
    haas, model, postgres
):
    command_running = threading.Event()
    model_may_answer = threading.Event()

    def hold_the_answer_to_a_command_output(request):
        if request["input"][-1]["type"] == "function_call_output":
            command_running.set()
            model_may_answer.wait()

    model.before_answering = hold_the_answer_to_a_command_output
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
            # Do the thing: the model starts a command that waits for a line, and the turn is
            # held at the model call that says the command is still running
            haas.send_message(session, "Read a line, then say what it was")
            assert command_running.wait(timeout=60)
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

        # Finish the thing: the model writes the line, and the command finishes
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

    items_before_restore, items_after_restore = (
        [
            {
                key: item[key]
                for key in ("type", "command", "exitCode", "aggregatedOutput", "text")
                if key in item
            }
            for turn in history
            for item in turn["items"]
        ]
        for history in (history_before_restore, history_after_restore)
    )

    assert items_before_restore == [
        {"type": "userMessage"},
        {
            "type": "commandExecution",
            "command": "/bin/sh -lc 'read line; echo \"got $line\"'",
            "exitCode": 0,
            "aggregatedOutput": "hello\r\ngot hello\r\n",
        },
        {"type": "agentMessage", "text": "The line was hello."},
    ]
    assert items_after_restore == items_before_restore
