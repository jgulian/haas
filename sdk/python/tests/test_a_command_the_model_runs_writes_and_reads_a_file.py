import psycopg
from support.history import history_items, wait_for_committed_history
from support.session import start_session


def test_a_command_the_model_runs_writes_and_reads_a_file(haas, model, postgres):
    session = start_session(haas, model)

    with psycopg.connect(postgres, autocommit=True) as connection:
        connection.execute("LISTEN agent_history_changed")

        haas.send_message(session, "Write hello to a file, then read it back")

        history = wait_for_committed_history(haas, connection, session)

    assert history_items(history) == [
        {
            "type": "message",
            "role": "user",
            "content": [
                {
                    "type": "input_text",
                    "text": "Write hello to a file, then read it back",
                }
            ],
        },
        {
            "type": "function_call",
            "call_id": "call_write_and_read",
            "name": "exec_command",
            "arguments": """{"cmd":"/bin/sh -lc 'echo hello > /tmp/note.txt && cat /tmp/note.txt'"}""",
        },
        {
            "type": "function_call_output",
            "call_id": "call_write_and_read",
            "output": "hello\n",
        },
        {
            "type": "message",
            "role": "assistant",
            "content": [
                {
                    "type": "output_text",
                    "text": "The file says hello.",
                    "annotations": [],
                }
            ],
            "status": "completed",
        },
    ]
