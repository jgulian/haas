"""Python client for the HaaS API."""

from typing import Any
from urllib.parse import quote

import httpx


class Client:
    """A client for the HaaS API at `base_url`. A session's coordinator calls are under
    `/coordinator` and its agent's are under `/harness`."""

    def __init__(self, base_url: str):
        self._http = httpx.Client(base_url=base_url)

    def upload(self, data: bytes) -> str:
        """Uploads the raw bytes and returns their opaque upload ID."""
        response = self._http.post("/uploads", content=data)
        response.raise_for_status()
        return response.json()["upload"]

    def delete_upload(self, upload: str) -> None:
        """Deletes the upload identified by the ID returned from `upload`."""
        response = self._http.delete(f"/uploads/{quote(upload, safe='')}")
        response.raise_for_status()

    def create_session(self) -> int:
        """Creates a session with no instances. It's frozen, so it runs nothing until it's
        unfrozen. Returns the session's ID."""
        response = self._http.post("/coordinator/sessions")
        response.raise_for_status()
        return response.json()["session"]

    def add_instance(self, session: int, vm: dict[str, Any]) -> int:
        """Adds an instance to the frozen `session`. `vm` specifies its backend and resources.
        Returns the instance's ID, which is unique only within `session`.

        The VM's disk can be made with an upload, which the worker reads only when it creates the
        VM, before its first boot, by naming it as the VM's `upload`, one of:

        - `{"WorkspaceArchive": upload}`: a tar.gz whose files go in `/workspace` on the image's
          root, keeping their owners and permissions.
        - `{"OciImage": upload}`: a single-image OCI layout tar, like `docker save --platform
          linux/amd64` writes, whose root replaces the image's. The image has to be linux/amd64
          Alpine with Alpine's Python at `/usr/bin/python3` (`apk add python3`), and set no
          entrypoint and expose no ports. The rest of its config is ignored, and only the
          image's kernel is used.

        For example, `{"Qemu": {"resources": ..., "upload": {"OciImage": upload}}}`. An upload
        that isn't there is an error here; anything wrong inside one faults the session when it
        starts."""
        response = self._http.post(
            f"/coordinator/sessions/{session}/instances", json=vm
        )
        response.raise_for_status()
        return response.json()["instance"]

    def configure_network(
        self,
        session: int,
        *,
        haas_control: str,
        prefix_length: int,
        addresses: dict[int, str],
    ) -> None:
        """Sets the frozen session's IPv4 subnet from the HaaS Control address and prefix
        length. `addresses` maps instance IDs to IPv4 addresses on that subnet. Omitted
        instances have no address. Add at least one instance before configuring the network.
        Once the session runs from a checkpoint, only the same settings can be applied."""
        response = self._http.put(
            f"/coordinator/sessions/{session}/network",
            json={
                "haas_control": haas_control,
                "prefix_length": prefix_length,
                "addresses": addresses,
            },
        )
        response.raise_for_status()

    def configure_allowed_hosts(
        self, session: int, instance: int, hosts: list[str]
    ) -> None:
        """Replaces the exact public hostnames `instance` may reach over HTTP, HTTPS and
        DNS. An empty list disables outbound access, the default. Configure this while
        the session is frozen and before it runs from a checkpoint."""
        response = self._http.put(
            f"/coordinator/sessions/{session}/instances/{instance}/allowed_hosts",
            json=hosts,
        )
        response.raise_for_status()

    def configure_codex_harness(
        self,
        session: int,
        agent: int,
        workspace: int | None,
        harness: dict[str, Any],
    ) -> None:
        """Gives the frozen `session` a Codex harness: its instance `agent` runs the agent and its
        instance `workspace` runs its commands, or `agent` does when there's no `workspace`.
        `harness` is the API's `CodexHarness` JSON. Sending it again changes nothing."""
        response = self._http.put(
            f"/coordinator/sessions/{session}/instances/{agent}/codex_harness",
            json={"workspace": workspace, "harness": harness},
        )
        response.raise_for_status()

    def delete_instance(self, session: int, instance: int) -> None:
        """Deletes `instance` from the frozen `session`."""
        response = self._http.delete(
            f"/coordinator/sessions/{session}/instances/{instance}"
        )
        response.raise_for_status()

    def freeze(self, session: int) -> None:
        """Freezes the unfrozen `session` at its last checkpoint: its instances stop."""
        response = self._http.post(f"/coordinator/sessions/{session}/freeze")
        response.raise_for_status()

    def unfreeze(self, session: int) -> None:
        """Unfreezes the frozen `session`: its instances start."""
        response = self._http.post(f"/coordinator/sessions/{session}/unfreeze")
        response.raise_for_status()

    def checkpoint(self, session: int, *, frozen: bool = False) -> int:
        """Requests a checkpoint of the unfrozen `session`, which is frozen once the checkpoint
        is taken when `frozen` is set. Returns the checkpoint's ID."""
        response = self._http.post(
            f"/coordinator/sessions/{session}/checkpoint",
            json={"frozen": frozen},
        )
        response.raise_for_status()
        return response.json()["checkpoint"]

    def restore(self, session: int, checkpoint: int) -> None:
        """Restores the frozen `session` to `checkpoint`, which can be any session's: `session`'s
        instances become the checkpoint's, and it runs on from the checkpoint once it's
        unfrozen."""
        response = self._http.post(
            f"/coordinator/sessions/{session}/restore",
            json={"checkpoint": checkpoint},
        )
        response.raise_for_status()

    def send_message(self, session: int, text: str) -> None:
        """Joins the agent's running turn, or starts one."""
        response = self._http.post(
            f"/harness/sessions/{session}/messages",
            json={"steer": {"text": text}},
        )
        response.raise_for_status()

    def history(self, session: int) -> list[dict]:
        """The agent's history, oldest first."""
        response = self._http.get(f"/harness/sessions/{session}/history")
        response.raise_for_status()
        return response.json()

    def interrupt(self, session: int) -> None:
        """Ends the agent's running turn."""
        response = self._http.post(
            f"/harness/sessions/{session}/messages", json="interrupt"
        )
        response.raise_for_status()
