import psycopg


def test_a_message_sent_to_a_session_reaches_the_model(haas, model, postgres):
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

        haas.send_message(session, "Say hello")

        for notification in connection.notifies(timeout=30):
            if notification.payload == str(session):
                break

    history = haas.history(session)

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
