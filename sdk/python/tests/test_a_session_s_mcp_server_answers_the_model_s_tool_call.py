import socket
import threading

import psycopg
import uvicorn
from mcp.server.auth.provider import AccessToken
from mcp.server.auth.settings import AuthSettings
from mcp.server.mcpserver import MCPServer
from support.history import history_items, wait_for_committed_history
from support.session import start_session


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
        session = start_session(
            haas,
            model,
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

            history = wait_for_committed_history(haas, connection, session)
    finally:
        http.should_exit = True
        serving.join()

    assert history_items(history) == [
        {
            "type": "message",
            "role": "user",
            "content": [{"type": "input_text", "text": "What's 2 + 3?"}],
        },
        {
            "type": "function_call",
            "call_id": "call_add",
            "name": "mcp__calculator__add",
            "arguments": '{"a":2,"b":3}',
        },
        {
            "type": "function_call_output",
            "call_id": "call_add",
            "output": [{"type": "input_text", "text": "5"}],
        },
        {
            "type": "message",
            "role": "assistant",
            "content": [
                {"type": "output_text", "text": "2 + 3 is 5.", "annotations": []}
            ],
            "status": "completed",
        },
    ]
