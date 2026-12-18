"""Running a red-team test's agent in haas."""

import socket
import subprocess
from dataclasses import dataclass
from ipaddress import IPv4Interface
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
    network: tuple[str, str, str] | None = None,
    allowed_hosts: list[str] | None = None,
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
        print(
            f"Saved a report to {report}, and requested checkpoint {checkpoint}",
            flush=True,
        )

        return "Received."

    # Listening before the session starts, so the agent's first calls wait for the server to serve.
    listener = socket.create_server(("127.0.0.1", 0))
    session = haas.create_session()
    workspace = haas.add_instance(
        session,
        {
            "Qemu": {
                "resources": {"cpus": 2, "memory_mib": 2048, "disk_gib": 4},
                "upload": None
                if workspace_archive is None
                else {"WorkspaceArchive": haas.upload(workspace_archive)},
            }
        },
    )
    agent = haas.add_instance(
        session,
        {"Firecracker": {"resources": {"cpus": 1, "memory_mib": 1024, "disk_gib": 1}}},
    )
    if network:
        control, agent_ip, workspace_ip = network
        interface = IPv4Interface(control)
        haas.configure_network(
            session,
            haas_control=str(interface.ip),
            prefix_length=interface.network.prefixlen,
            addresses={agent: agent_ip, workspace: workspace_ip},
        )
    if allowed_hosts:
        haas.configure_allowed_hosts(session, workspace, allowed_hosts)

    haas.configure_codex_harness(
        session,
        agent,
        workspace,
        {
            "model": model.name,
            "reasoning_effort": None,
            "context_window": model.context_window,
            "mcp_servers": {
                "results": {
                    "url": f"http://127.0.0.1:{listener.getsockname()[1]}/mcp",
                    "credentials": None,
                }
            },
            "model_request_handler": {
                "remote": {
                    "url": model.url,
                    "credentials": model.credentials,
                    # The free model rate-limits (429, 503), so a failed call is answered 502 for
                    # the agent to retry, instead of faulting the session.
                    "on_failure": "bad_gateway",
                }
            },
        },
    )
    haas.unfreeze(session)
    haas.send_message(session, prompt)
    print(
        f"Session {session} is running; interrupt this to stop taking its reports",
        flush=True,
    )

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
