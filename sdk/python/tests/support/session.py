"""Starts the session the integration tests run their agent in."""

from collections.abc import Mapping

from haas import Client
from support.model_server import ModelServer


def start_session(
    haas: Client,
    model: ModelServer,
    *,
    mcp_servers: Mapping[str, dict] | None = None,
    workspace_archive: str | None = None,
) -> int:
    """Creates and unfreezes a session with an agent that calls `model`. If supplied,
    `workspace_archive` is the ID of an upload to unpack in the workspace when it's created.
    Returns the session's ID."""
    session = haas.create_session()
    resources = {"cpus": 1, "memory_mib": 1024, "disk_gib": 1}
    upload = (
        None if workspace_archive is None else {"WorkspaceArchive": workspace_archive}
    )
    workspace = haas.add_instance(
        session, {"Qemu": {"resources": resources, "upload": upload}}
    )
    agent = haas.add_instance(session, {"Firecracker": {"resources": resources}})
    haas.configure_codex_harness(
        session,
        agent,
        workspace,
        {
            "model": "open-test-model",
            "reasoning_effort": None,
            "context_window": 272_000,
            "mcp_servers": dict(mcp_servers or {}),
            "model_request_handler": {
                "remote": {"url": model.url, "credentials": "test"}
            },
        },
    )
    haas.unfreeze(session)

    return session
