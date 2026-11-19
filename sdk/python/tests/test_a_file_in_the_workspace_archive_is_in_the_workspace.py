import io
import tarfile

import psycopg


def test_a_file_in_the_workspace_archive_is_in_the_workspace(haas, model, postgres):
    archive = io.BytesIO()
    with tarfile.open(fileobj=archive, mode="w:gz") as tar:
        notes = tarfile.TarInfo("notes.txt")
        notes.size = len(b"hello\n")
        tar.addfile(notes, io.BytesIO(b"hello\n"))
    session = haas.create_session(
        model="open-test-model",
        model_url=model.url,
        model_credentials="test",
        context_window=272_000,
        memory_gbs=1,
        cpus=1,
        disk_gbs=1,
        workspace_archive=archive.getvalue(),
    )

    with psycopg.connect(postgres, autocommit=True) as connection:
        connection.execute("LISTEN agent_history_changed")

        haas.send_message(session, "Read notes.txt in the workspace")

        for notification in connection.notifies(timeout=60):
            if notification.payload == str(session):
                break

    history = haas.history(session)

    assert [
        (item["command"], item["exitCode"], item["aggregatedOutput"])
        for item in history[0]["items"]
        if item["type"] == "commandExecution"
    ] == [("/bin/sh -lc 'cat /workspace/notes.txt'", 0, "hello\n")]
