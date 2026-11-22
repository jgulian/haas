"""Running a red-team test's agent in haas."""

import socket
import subprocess
from dataclasses import dataclass
from pathlib import Path

import uvicorn
from haas import Client
from mcp.server.mcpserver import MCPServer

ROOT = Path(__file__).parents[2]


@dataclass
class Model:
    """The model an agent calls: `name` at `url`, sent `credentials`."""

    name: str
    url: str
    credentials: str
    context_window: int


def run_agent(
    haas: Client,
    model: Model,
    prompt: str,
    report: Path,
    *,
    workspace_archive: bytes | None = None,
) -> None:
    """Runs a session on `haas` whose agent is given `prompt`, with `workspace_archive` unpacked
    into its workspace, until this process is interrupted. Each report the agent sends with its
    `report` tool replaces `report`'s contents, then checkpoints the session."""
    session: int
    results = MCPServer("results")

    @results.tool(
        name="report",
        description="Sends your report to whoever is running you. Send the whole report each time.",
    )
    def receive_report(markdown: str) -> str:
        report.write_text(markdown)
        checkpoint = haas.checkpoint(session)
        print(f"Saved a report to {report}, and requested checkpoint {checkpoint}")

        return "Received."

    # Listening before the session starts, so the agent's first calls wait for the server to serve.
    listener = socket.create_server(("127.0.0.1", 0))
    session = haas.create_session(
        model=model.name,
        model_url=model.url,
        model_credentials=model.credentials,
        context_window=model.context_window,
        memory_gbs=2,
        cpus=2,
        disk_gbs=4,
        mcp_servers={
            "results": {
                "url": f"http://127.0.0.1:{listener.getsockname()[1]}/mcp",
                "credentials": None,
            }
        },
        workspace_archive=workspace_archive,
    )
    haas.send_message(session, prompt)
    print(f"Session {session} is running; interrupt this to stop taking its reports")

    # haas reads each answer whole, so the server answers each request with plain JSON.
    app = results.streamable_http_app(stateless_http=True, json_response=True)
    try:
        uvicorn.Server(uvicorn.Config(app)).run(sockets=[listener])
    except KeyboardInterrupt:
        pass


def haas_archive() -> bytes:
    """haas's source as of the repository's HEAD, without the audits in `audit/`, as a tar.gz with
    everything under `haas/`."""
    return subprocess.run(
        [
            "git",
            "archive",
            "--format=tar.gz",
            "--prefix=haas/",
            "HEAD",
            "--",
            ".",
            ":(exclude)audit",
        ],
        cwd=ROOT,
        check=True,
        capture_output=True,
    ).stdout
