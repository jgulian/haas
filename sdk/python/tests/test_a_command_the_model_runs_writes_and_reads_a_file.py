import psycopg


def test_a_command_the_model_runs_writes_and_reads_a_file(haas, model, postgres):
    session = haas.create_session(
        model="open-test-model",
        model_url=model.url,
        model_credentials="test",
        context_window=272_000,
        memory_gbs=1,
        cpus=1,
        disk_gbs=1,
    )

    with psycopg.connect(postgres, autocommit=True) as connection:
        connection.execute("LISTEN agent_history_changed")

        haas.send_message(session, "Write hello to a file, then read it back")

        for notification in connection.notifies(timeout=60):
            if notification.payload == str(session):
                break

    history = haas.history(session)

    assert [turn["status"] for turn in history] == ["completed"]
    assert [
        {
            key: item[key]
            for key in ("type", "content", "command", "exitCode", "aggregatedOutput", "text")
            if key in item
        }
        for item in history[0]["items"]
    ] == [
        {
            "type": "userMessage",
            "content": [
                {
                    "type": "text",
                    "text": "Write hello to a file, then read it back",
                    "text_elements": [],
                }
            ],
        },
        {
            "type": "commandExecution",
            "command": "/bin/sh -lc 'echo hello > /tmp/note.txt && cat /tmp/note.txt'",
            "exitCode": 0,
            "aggregatedOutput": "hello\n",
        },
        {"type": "agentMessage", "text": "The file says hello."},
    ]
