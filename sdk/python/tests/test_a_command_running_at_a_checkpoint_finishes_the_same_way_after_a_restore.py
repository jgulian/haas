import json
import threading

import psycopg
from support.history import history_items, wait_for_committed_history
from support.session import start_session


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
    session = start_session(haas, model)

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
            "content": [
                {"type": "input_text", "text": "Read a line, then say what it was"}
            ],
        },
        {
            "type": "function_call",
            "call_id": "call_read_a_line",
            "name": "exec_command",
            "arguments": r"""{"cmd":"/bin/sh -lc 'read line; echo \"got $line\"'"}""",
        },
        {
            "type": "function_call_output",
            "call_id": "call_read_a_line",
            "output": "hello\r\ngot hello\r\n",
        },
        {
            "type": "message",
            "role": "assistant",
            "content": [
                {
                    "type": "output_text",
                    "text": "The line was hello.",
                    "annotations": [],
                }
            ],
            "status": "completed",
        },
    ]
    assert history_items(history_after_restore) == history_items(history_before_restore)
