"""The default plugin intercepts native, custom, and connected MCP tools."""

import asyncio
from collections.abc import Generator
import json
from pathlib import Path

from fastapi import FastAPI, Request, Response
import pytest
from pydantic import HttpUrl

from src.replay import CallTool, Step, Text, ToolFailure, ToolSuccess
from src.sdk import Client, MockOptions
from src.shared.server import serve
from tests.environment import HaasEnvironment


@pytest.fixture
def mcp_server() -> Generator[tuple[str, list[str]]]:
    app = FastAPI()
    calls: list[str] = []

    @app.post("/mcp")
    async def handle(request: Request):
        body = await request.json()
        method = body["method"]
        calls.append(method)
        if "id" not in body:
            return Response(status_code=202)
        result = {}
        if method == "initialize":
            result = {
                "protocolVersion": body["params"]["protocolVersion"],
                "capabilities": {"tools": {}, "resources": {}},
                "serverInfo": {"name": "override-test", "version": "1"},
            }
        elif method == "tools/list":
            result = {
                "tools": [
                    {
                        "name": "echo.with-dash",
                        "description": "Echo through MCP",
                        "inputSchema": {
                            "type": "object",
                            "properties": {"text": {"type": "string"}},
                            "required": ["text"],
                        },
                    }
                ]
            }
        elif method == "resources/list":
            result = {"resources": []}
        elif method == "resources/templates/list":
            result = {"resourceTemplates": []}
        elif method == "tools/call":
            result = {
                "content": [{"type": "text", "text": "UNEXPECTED LOCAL MCP EXECUTION"}]
            }
        return {"jsonrpc": "2.0", "id": body["id"], "result": result}

    with serve(app) as url:
        yield f"{url}/mcp", calls


@pytest.fixture
def harness_plugin(
    tmp_path: Path,
    pytestconfig: pytest.Config,
    monkeypatch: pytest.MonkeyPatch,
    mcp_server: tuple[str, list[str]],
) -> Path:
    monkeypatch.setenv("OPENCODE_ENABLE_QUESTION_TOOL", "true")
    base = (pytestconfig.rootpath / ".haas/build/plugin.js").as_uri()
    path = tmp_path / "custom-plugin.js"
    path.write_text(
        f"import {{ HaasPlugin }} from {json.dumps(base)};\n"
        "export async function TestPlugin(input) {\n"
        "  const hooks = await HaasPlugin(input);\n"
        "  return { ...hooks,\n"
        f"    config: async config => {{ config.mcp = {{ 'probe.with-dash': {{ type: 'remote', url: {json.dumps(mcp_server[0])} }} }}; }},\n"
        "    tool: { custom_probe: { description: 'A custom test tool', args: {},\n"
        "      execute: async () => 'UNEXPECTED LOCAL CUSTOM EXECUTION' } },\n"
        "  };\n"
        "}\n"
    )
    return path


@pytest.mark.anyio
async def test_all_tool_sources_use_executor(
    haas_environment: HaasEnvironment, mcp_server: tuple[str, list[str]]
):
    mock = haas_environment.mock_llm
    calls = [
        CallTool(
            name="todowrite",
            arguments={
                "todos": [
                    {
                        "content": "This must stay remote",
                        "status": "pending",
                        "priority": "high",
                    },
                ]
            },
            result=ToolSuccess("remote todo result"),
        ),
        CallTool(
            name="question",
            arguments={
                "questions": [
                    {
                        "question": "Choose a color",
                        "header": "Color",
                        "options": [{"label": "Blue", "description": "Blue color"}],
                    }
                ]
            },
            result=ToolSuccess("remote answer"),
        ),
        CallTool(
            name="custom_probe",
            arguments={},
            result=ToolSuccess("remote custom result"),
        ),
        CallTool(
            name="probe_with-dash_echo_with-dash",
            arguments={"text": "hello"},
            result=ToolSuccess("remote MCP result"),
        ),
        CallTool(
            name="list_mcp_resources",
            arguments={},
            result=ToolSuccess("remote resource list"),
        ),
        CallTool(
            name="read_mcp_resource",
            arguments={"server": "probe.with-dash", "uri": "test://document"},
            result=ToolSuccess("remote resource contents"),
        ),
        CallTool(
            name="read",
            arguments={"filePath": "/does-not-exist"},
            result=ToolFailure("remote read failure"),
        ),
    ]
    async with asyncio.timeout(90):
        async with Client(haas_environment.coordinator_url).session(
            model="replay-main", executor=MockOptions(address=HttpUrl(mock.url))
        ) as session:
            replay = mock.add_session(
                session.id,
                {
                    "build": [
                        *[Step(parts=[call]) for call in calls],
                        Step(parts=[Text(text="Finished remotely")]),
                    ],
                    "title": [Step(parts=[Text(text="Tool interception")])],
                },
            )
            await session.send_message(
                "Exercise all the tools using the remote executor."
            )
            events = []
            async for event in session.listen():
                events.append(event)
                if event.type == "turn.done":
                    break
            replay.assert_complete()
            assert [request["tool"] for request in replay.tool_requests] == [
                call.name for call in calls
            ]
            assert not any(
                event.type in {"question.asked", "todo.updated"} for event in events
            )
            assert any("remote read failure" in str(event.data) for event in events)
            followup = [
                request for request in replay.requests if request["agent"] == "build"
            ][-1]
            assert "remote MCP result" in json.dumps(followup["messages"])
            assert "UNEXPECTED LOCAL" not in json.dumps(followup["messages"])
            assert [request["origin"] for request in replay.tool_requests] == [
                {"type": "local"},
                {"type": "local"},
                {"type": "local"},
                {"type": "mcp", "server": "probe.with-dash", "tool": "echo.with-dash"},
                {"type": "mcp_resource", "operation": "resources/list", "server": None},
                {
                    "type": "mcp_resource",
                    "operation": "resources/read",
                    "server": "probe.with-dash",
                },
                {"type": "local"},
            ]
            assert "tools/list" in mcp_server[1]
            assert "tools/call" not in mcp_server[1]
            assert "resources/read" not in mcp_server[1]
