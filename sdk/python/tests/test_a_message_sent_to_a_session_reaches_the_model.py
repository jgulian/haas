def test_a_message_sent_to_a_session_reaches_the_model(haas, model):
    session = haas.create_session(
        model="open-test-model",
        model_url=model.url,
        model_credentials="test",
        context_window=272_000,
        memory_gbs=1,
        cpus=1,
        disk_gbs=1,
    )

    haas.send_message(session, "Say hello")
