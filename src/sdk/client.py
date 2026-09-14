"""Async sessions for the coordinator's public API."""

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from urllib.parse import quote
import httpx
from src.shared.models import (
    BwrapOptions,
    ExecutorOptions,
    Message,
    SessionCreate,
    SessionCreated,
    SessionEvent,
)


Event = SessionEvent


class StreamError(RuntimeError):
    """The coordinator reported a failed turn or closed before completion."""

    def __init__(self, message: str, event: Event | None = None):
        super().__init__(message)
        self.event = event


async def _events(response: httpx.Response) -> AsyncGenerator[Event]:
    data: list[str] = []
    async for line in response.aiter_lines():
        if line.startswith("data:"):
            data.append(line[5:].removeprefix(" "))
        elif not line and data:
            event = Event.model_validate_json("\n".join(data))
            data.clear()
            yield event
    raise StreamError("Event stream disconnected; call listen() to resume")


class Session:
    def __init__(self, session_id: str, http: httpx.AsyncClient):
        self.id = session_id
        self._http = http
        self._path = f"sessions/{quote(session_id, safe='')}"
        self._response: httpx.Response | None = None
        self.cursor = 0
        self._listening = False
        self._closed = False

    async def send_message(self, message: str) -> None:
        """Submit a turn; a busy harness rejects overlapping messages."""
        if self._closed:
            raise RuntimeError("Session is closed")
        response = await self._http.post(
            f"{self._path}/messages", json=Message(message=message).model_dump()
        )
        response.raise_for_status()

    async def listen(self) -> AsyncGenerator[Event]:
        """Follow events after cursor. Close this iterator before listening again.

        The cursor advances before delivery, not after application processing.
        Turn completion does not close the session event stream.
        """
        if self._closed:
            raise RuntimeError("Session is closed")
        if self._listening:
            raise RuntimeError("A listener is already active")
        self._listening = True
        try:
            async with self._http.stream(
                "GET", f"{self._path}/events", params={"after": self.cursor}
            ) as response:
                self._response = response
                response.raise_for_status()
                async for event in _events(response):
                    if event.session_id != self.id:
                        raise StreamError("Event belongs to another session", event)
                    if event.id <= self.cursor:
                        continue
                    if event.id != self.cursor + 1:
                        raise StreamError("Event history has a gap", event)
                    self.cursor = event.id
                    if event.type == "error":
                        raise StreamError(f"Turn failed: {event.data}", event)
                    yield event
        finally:
            self._response = None
            self._listening = False

    async def _close(self) -> None:
        self._closed = True
        try:
            if self._response is not None:
                await self._response.aclose()
        finally:
            response = await self._http.delete(self._path)
            response.raise_for_status()


class Client:
    def __init__(self, coordinator_url: str, *, timeout: float = 300):
        self.coordinator_url = coordinator_url.rstrip("/") + "/"
        self.timeout = timeout

    @asynccontextmanager
    async def session(
        self,
        *,
        model: str,
        repository_url: str | None = None,
        small_model: str | None = None,
        executor: ExecutorOptions | None = None,
    ) -> AsyncGenerator[Session]:
        """Own a remote session and its HTTP connections until context exit."""
        options = SessionCreate(
            model=model,
            small_model=small_model,
            repository_url=repository_url,
            executor=executor if executor is not None else BwrapOptions(),
        )
        async with httpx.AsyncClient(
            base_url=self.coordinator_url, timeout=self.timeout
        ) as http:
            response = await http.post("sessions", json=options.model_dump(mode="json"))
            response.raise_for_status()
            session_id = SessionCreated.model_validate(response.json()).session_id
            session = Session(session_id, http)
            try:
                yield session
            finally:
                await session._close()
