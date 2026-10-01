import json
import os
import uuid
from collections.abc import AsyncGenerator, Awaitable, Callable, Iterable, Mapping
from dataclasses import asdict
from pathlib import Path
from typing import Any, Self

import httpx

from .models import (
    Conflict,
    Consistency,
    HaasError,
    InvalidRequest,
    LogPage,
    LogRow,
    ModelCall,
    NotFound,
    Tool,
    ToolCall,
)
from .responder import Responder
from .retry import Retryable, retry
from .state import State

# How long each long poll waits on the server for new rows.
FOLLOW_WAIT_MS = 30_000


class Haas:
    """An asyncio client for the HaaS API. Use it as an async context manager.

    `base_url` defaults to the `HAAS_URL` environment variable.

    With `state`, a local file records the IDs behind idempotency keys, log cursors and
    answers not yet accepted, so a restarted program picks up where it left off. While the API
    is unreachable or failing, every call retries with backoff, forever or until
    `give_up_after` seconds of failure, and then raises ApiUnavailable.
    """

    def __init__(
        self,
        base_url: str | None = None,
        *,
        state: str | Path | None = None,
        give_up_after: float | None = None,
    ) -> None:
        base_url = base_url or os.environ.get("HAAS_URL")
        if not base_url:
            raise HaasError("Pass base_url or set HAAS_URL to the HaaS API's URL")
        self.base_url = base_url.rstrip("/")
        self._give_up_after = give_up_after
        self._state = State(state, self.base_url) if state is not None else None
        self._http = httpx.AsyncClient(
            base_url=self.base_url,
            timeout=httpx.Timeout(60, read=FOLLOW_WAIT_MS / 1000 + 30),
        )

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self.close()

    async def close(self) -> None:
        await self._http.aclose()
        if self._state is not None:
            self._state.close()

    async def create_workspace(
        self,
        archive: str | Path | None = None,
        *,
        idempotency_key: str | None = None,
        consistency: Consistency | None = None,
    ) -> "Workspace":
        """Upload a gzip tar archive, if any, and ask for a workspace built from it."""
        saved = self._saved("workspaces", idempotency_key)
        if saved is not None:
            return Workspace(self, saved)

        config = {
            "consistency": asdict(consistency or Consistency()),
            "idempotency_key": idempotency_key or new_key(),
        }
        files: list[tuple[str, Any]] = [
            ("config", (None, json.dumps(config), "application/json"))
        ]
        if archive is not None:
            path = Path(archive)
            files.append(
                ("archive", (path.name, path.read_bytes(), "application/gzip"))
            )
        body = await self._request("POST", "/workspaces", files=files)
        self._save("workspaces", idempotency_key, body["workspace_id"])
        return Workspace(self, body["workspace_id"])

    def workspace(self, workspace_id: int) -> "Workspace":
        return Workspace(self, workspace_id)

    def thread(self, thread_id: int) -> "Thread":
        return Thread(self, thread_id)

    def responder(
        self,
        workspaces: Iterable["Workspace | int"],
        *,
        model: Callable[[ModelCall], Awaitable[list[dict[str, Any]]]] | None = None,
        tools: Mapping[str, Callable[[Any, ToolCall], Awaitable[str]]] | None = None,
    ) -> Responder:
        """Answer the model and client-tool requests of every thread on the workspaces."""
        return Responder(
            self.base_url,
            [w.id if isinstance(w, Workspace) else w for w in workspaces],
            model=model,
            tools=tools or {},
            state=self._state,
            give_up_after=self._give_up_after,
        )

    def _saved(self, kind: str, name: str | None) -> int | None:
        if self._state is None or name is None:
            return None
        return self._state.key(kind, name)

    def _save(self, kind: str, name: str | None, id: int) -> None:
        if self._state is not None and name is not None:
            self._state.set_key(kind, name, id)

    async def _request(self, method: str, path: str, **kwargs: Any) -> Any:
        return await retry(
            self._give_up_after, lambda: self._attempt(method, path, **kwargs)
        )

    async def _attempt(self, method: str, path: str, **kwargs: Any) -> Any:
        """One request. Raises Retryable when the API is unreachable or fails with a 5xx."""
        try:
            response = await self._http.request(method, path, **kwargs)
        except httpx.TransportError as error:
            raise Retryable(f"{method} {path}: {error!r}") from error
        if response.status_code >= 500:
            raise Retryable(f"{method} {path}: {response.status_code}")
        if response.is_success:
            return response.json() if response.content else None

        try:
            message = response.json()["error"]
        except (ValueError, KeyError, TypeError):
            message = response.text
        error = {400: InvalidRequest, 404: NotFound, 409: Conflict}.get(
            response.status_code, HaasError
        )
        raise error(f"{method} {path}: {response.status_code} {message}")


def new_key() -> str:
    """A key for a call the program didn't name, so retrying it can't repeat it."""
    return uuid.uuid4().hex


class Workspace:
    def __init__(self, client: Haas, workspace_id: int) -> None:
        self._client = client
        self.id = workspace_id

    async def create_thread(
        self,
        *,
        model: str,
        harness: str = "opencode",
        system_prompt: str | None = None,
        tools: Iterable[Tool] = (),
        name: str | None = None,
        agent: str | None = None,
        reasoning_effort: str | None = None,
        idempotency_key: str | None = None,
    ) -> "Thread":
        client = self._client
        saved_as = None if idempotency_key is None else f"{self.id}/{idempotency_key}"
        saved = client._saved("threads", saved_as)
        if saved is not None:
            return Thread(client, saved)

        metadata = {
            key: value
            for key, value in (
                ("name", name),
                ("agent", agent),
                ("reasoning_effort", reasoning_effort),
            )
            if value is not None
        }
        metadata["model"] = model
        body = await client._request(
            "POST",
            "/threads",
            json={
                "workspace_id": self.id,
                "harness": harness,
                "system_prompt": system_prompt,
                "tools": [asdict(tool) for tool in tools],
                "metadata": metadata,
                "idempotency_key": idempotency_key or new_key(),
            },
        )
        client._save("threads", saved_as, body["thread_id"])
        return Thread(client, body["thread_id"])

    async def delete(self) -> None:
        """Mark the workspace and its threads dead. Deleting again succeeds."""
        await self._client._request("DELETE", f"/workspaces/{self.id}")


class Thread:
    def __init__(self, client: Haas, thread_id: int) -> None:
        self._client = client
        self.id = thread_id

    async def send(self, text: str, *, idempotency_key: str | None = None) -> int:
        """Send a user message once, however often it's retried; returns its event ID."""
        return await self._append(
            "messages", {"type": "user_message", "text": text}, idempotency_key
        )

    async def interrupt(self, *, idempotency_key: str | None = None) -> int:
        """Interrupt the current turn; returns the interrupt's event ID."""
        return await self._append("interrupt", {"type": "interrupt"}, idempotency_key)

    async def _append(
        self, path: str, data: dict[str, Any], idempotency_key: str | None
    ) -> int:
        """Posts a message or interrupt. The server doesn't deduplicate them, so before
        repeating one whose first attempt may have landed, it looks for the key in the log."""
        client = self._client
        kind = "messages" if path == "messages" else "interrupts"
        name = None if idempotency_key is None else f"{self.id}/{idempotency_key}"
        saved = client._saved(kind, name)
        if saved is not None:
            return saved

        key = idempotency_key or new_key()
        # A key the program chose may have been sent by an earlier run that died.
        search = idempotency_key is not None

        async def attempt() -> int:
            nonlocal search
            if search:
                found = await self._find(data["type"], key)
                if found is not None:
                    return found
            search = True
            body = await client._attempt(
                "POST",
                f"/threads/{self.id}/{path}",
                json={
                    **{k: v for k, v in data.items() if k != "type"},
                    "idempotency_key": key,
                },
            )
            return body["event_id"]

        event_id = await retry(client._give_up_after, attempt)
        client._save(kind, name, event_id)
        return event_id

    async def _find(self, kind: str, key: str) -> int | None:
        """The event ID of the message or interrupt carrying `key`, if the log has one."""
        after = 0
        while True:
            body = await self._client._attempt(
                "GET", f"/threads/{self.id}/log", params={"after": after, "limit": 1000}
            )
            for row in body["rows"]:
                data = row["data"]
                if (
                    row["type"] == "response"
                    and isinstance(data, dict)
                    and data.get("type") == kind
                    and data.get("idempotency_key") == key
                ):
                    return row["event_id"]
            if not body["rows"]:
                return None
            after = body["next"]

    async def read(self, after: int = 0, limit: int = 100, wait_ms: int = 0) -> LogPage:
        """Log rows after `after`, waiting up to wait_ms for the first one."""
        body = await self._client._request(
            "GET",
            f"/threads/{self.id}/log",
            params={"after": after, "limit": limit, "wait_ms": wait_ms},
        )
        return LogPage(rows=[LogRow(**row) for row in body["rows"]], next=body["next"])

    async def follow(
        self, after: int | None = None, *, replay: bool = False
    ) -> AsyncGenerator[LogRow, None]:
        """Yield log rows as they arrive, forever.

        By default it resumes after the last row the program consumed, as saved in the state
        file (or from the start without one); `replay` starts from the beginning and `after`
        after that event. A row counts as consumed once the program asks for the next one.
        A `rollback` row means the events in its `rolled_back` range were deleted: drop them.
        """
        state = self._client._state
        if after is None:
            after = 0 if replay or state is None else state.cursor(self.id)
        while True:
            page = await self.read(after, limit=1000, wait_ms=FOLLOW_WAIT_MS)
            for row in page.rows:
                yield row
                after = row.event_id
                if state is not None:
                    state.set_cursor(self.id, after)

    async def delete(self) -> None:
        """Mark the thread dead. Deleting again succeeds."""
        await self._client._request("DELETE", f"/threads/{self.id}")
