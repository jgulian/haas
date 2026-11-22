import socket
import threading

import psycopg
import uvicorn
from mcp.server.auth.provider import AccessToken
from mcp.server.auth.settings import AuthSettings
from mcp.server.mcpserver import MCPServer


class _Credentials:
    """Accepts only the bearer token `test`."""

    async def verify_token(self, token: str) -> AccessToken | None:
        if token != "test":
            return None

        return AccessToken(token=token, client_id="haas", scopes=[])


def test_a_session_s_mcp_server_answers_the_model_s_tool_call(haas, model, postgres):
    calculator = MCPServer(
        "calculator",
        token_verifier=_Credentials(),
        auth=AuthSettings.model_validate(
            {"issuer_url": "http://127.0.0.1", "resource_server_url": None}
        ),
    )

    @calculator.tool(description="Adds two numbers")
    def add(a: int, b: int) -> str:
        return str(a + b)

    # haas reads each answer whole, so the server answers each request with plain JSON.
    app = calculator.streamable_http_app(stateless_http=True, json_response=True)
    listener = socket.create_server(("127.0.0.1", 0))
    http = uvicorn.Server(uvicorn.Config(app))
    serving = threading.Thread(target=http.run, kwargs={"sockets": [listener]})
    serving.start()
    try:
        session = haas.create_session(
            model="open-test-model",
            model_url=model.url,
            model_credentials="test",
            context_window=272_000,
            memory_gbs=1,
            cpus=1,
            disk_gbs=1,
            mcp_servers={
                "calculator": {
                    "url": f"http://127.0.0.1:{listener.getsockname()[1]}/mcp",
                    "credentials": "test",
                }
            },
        )

        with psycopg.connect(postgres, autocommit=True) as connection:
            connection.execute("LISTEN agent_history_changed")

            haas.send_message(session, "What's 2 + 3?")

            for notification in connection.notifies(timeout=60):
                if notification.payload == str(session):
                    break
    finally:
        http.should_exit = True
        serving.join()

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
