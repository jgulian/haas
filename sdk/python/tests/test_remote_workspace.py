"""SDK → main/OpenCode → workspace-server → scripted VM, over two turns."""

import httpx
import pytest
from haas import Haas
from support.turns import replay, send_turn, workspace_round_trip
from support.vm import round_trip


@pytest.mark.scripted
@pytest.mark.two_process
@pytest.mark.parametrize("workspace_tools", [round_trip("remote-value")])
def test_two_processes_execute_tools_and_preserve_history(remote_workspace_environment):
    environment = remote_workspace_environment
    client = Haas(base_url=environment.url)
    session = None
    try:
        session = client.sessions.create(archive=environment.archive)
        environment.model.program(session.id, workspace_round_trip("remote-value"))

        # Only the worker receives the VM scenario and owns the uploaded archive.
        allocations = list((environment.workspace_state / "workspaces").iterdir())
        assert len(allocations) == 1
        workspace = allocations[0]
        stored_archive = workspace / "workspace.tar.gz"
        assert stored_archive.read_bytes() == environment.archive.read_bytes()
        assert not (environment.harness_state / "workspaces").exists()

        first = send_turn(session, "Store remote-value", "Stored remote-value.")
        cursor = session.cursor
        second = send_turn(session, "Read the stored value", "Read remote-value.")
        assert second[0].cursor > cursor
        environment.model.assert_done(session.id)

        session.stop()
        history = replay(session)
        assert history[: len(first)] == first
        after_first_turn = [batch for batch in history if batch.cursor > cursor]
        assert after_first_turn[: len(second)] == second

        # Session teardown must reach the worker, while archives/history are retained.
        response = httpx.get(
            f"{environment.workspace_url}/workspaces/{workspace.name}/metadata"
        )
        assert response.status_code == 500
        assert "Unknown workspace" in response.text
        assert stored_archive.exists()
    finally:
        try:
            if session is not None:
                session.stop()
        finally:
            client.close()
