"""Starts the session the integration tests run their agent in."""

import base64
from collections.abc import Mapping

from haas import Client
from support.haas_server import image
from support.model_server import ModelServer


def start_session(
    haas: Client,
    model: ModelServer,
    *,
    mcp_servers: Mapping[str, dict] | None = None,
    workspace_archive: bytes | None = None,
) -> int:
    """Creates a session with a workspace instance, with `workspace_archive` unpacked into its
    workspace, and an agent instance whose model calls go to `model`, and unfreezes it. Returns the
    session's ID."""
    session = haas.create_session()
    workspace = haas.add_instance(
        session,
        {
            "Qemu": {
                "image": str(image("alpine-qemu")),
                "resources": {"cpus": 1, "memory_mib": 1024, "disk_gib": 1},
            }
        },
    )
    agent = haas.add_instance(
        session,
        {
            "Firecracker": {
                "image": str(image("alpine-firecracker")),
                "resources": {"cpus": 1, "memory_mib": 1024},
            }
        },
    )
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
            "workspace_archive": None
            if workspace_archive is None
            else base64.b64encode(workspace_archive).decode(),
        },
    )
    haas.unfreeze(session)

    return session
