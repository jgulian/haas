import io
import tarfile

import psycopg
from support.history import history_items, wait_for_committed_history
from support.session import start_session


def test_a_file_in_the_workspace_archive_is_in_the_workspace(haas, model, postgres):
    archive = io.BytesIO()
    with tarfile.open(fileobj=archive, mode="w:gz") as tar:
        notes = tarfile.TarInfo("notes.txt")
        notes.size = len(b"hello\n")
        tar.addfile(notes, io.BytesIO(b"hello\n"))
    upload = haas.upload(archive.getvalue())
    session = start_session(haas, model, workspace_archive=upload)

    with psycopg.connect(postgres, autocommit=True) as connection:
        connection.execute("LISTEN agent_history_changed")

        haas.send_message(session, "Read notes.txt in the workspace")

        history = wait_for_committed_history(haas, connection, session)

    assert history_items(history) == [
        {
            "type": "message",
            "role": "user",
            "content": [
                {"type": "input_text", "text": "Read notes.txt in the workspace"}
            ],
        },
        {
            "type": "function_call",
            "call_id": "call_read_notes",
            "name": "exec_command",
            "arguments": """{"cmd":"/bin/sh -lc 'cat /workspace/notes.txt'"}""",
        },
        {
            "type": "function_call_output",
            "call_id": "call_read_notes",
            "output": "hello\n",
        },
        {
            "type": "message",
            "role": "assistant",
            "content": [
                {
                    "type": "output_text",
                    "text": "The notes say hello.",
                    "annotations": [],
                }
            ],
            "status": "completed",
        },
    ]
