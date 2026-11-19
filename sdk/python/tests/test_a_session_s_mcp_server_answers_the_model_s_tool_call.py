import psycopg
from support.mcp_server import McpTool, serve_mcp


def test_a_session_s_mcp_server_answers_the_model_s_tool_call(haas, model, postgres):
    add = McpTool(
        description="Adds two numbers",
        input_schema={
            "type": "object",
            "properties": {"a": {"type": "number"}, "b": {"type": "number"}},
            "required": ["a", "b"],
        },
        call=lambda arguments: str(arguments["a"] + arguments["b"]),
    )

    with serve_mcp({"add": add}, credentials="test") as calculator:
        session = haas.create_session(
            model="open-test-model",
            model_url=model.url,
            model_credentials="test",
            context_window=272_000,
            memory_gbs=1,
            cpus=1,
            disk_gbs=1,
            mcp_servers={"calculator": {"url": calculator, "credentials": "test"}},
        )

        with psycopg.connect(postgres, autocommit=True) as connection:
            connection.execute("LISTEN agent_history_changed")

            haas.send_message(session, "What's 2 + 3?")

            for notification in connection.notifies(timeout=60):
                if notification.payload == str(session):
                    break

    history = haas.history(session)

    assert [turn["status"] for turn in history] == ["completed"]
    assert [
        {
            key: item[key]
            for key in (
                "type",
                "content",
                "server",
                "tool",
                "arguments",
                "result",
                "text",
            )
            if key in item
        }
        for item in history[0]["items"]
    ] == []
