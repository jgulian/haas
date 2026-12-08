import psycopg
from support.history import history_items, wait_for_committed_history
from support.session import start_session


def test_a_message_sent_to_a_session_reaches_the_model(haas, model, postgres):
    session = start_session(haas, model)

    with psycopg.connect(postgres, autocommit=True) as connection:
        connection.execute("LISTEN agent_history_changed")

        haas.send_message(session, "Say hello")

        history = wait_for_committed_history(haas, connection, session)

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
