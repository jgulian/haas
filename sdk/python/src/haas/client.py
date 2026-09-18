from pathlib import Path
from urllib.parse import quote

import httpx

from .stream import EventStream


class Haas:
    def __init__(
        self,
        base_url: str = "http://localhost:8787",
        *,
        timeout: float = 300,
        http_client: httpx.Client | None = None,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._timeout = timeout
        self._http = http_client if http_client is not None else httpx.Client()
        self._streams: set[EventStream] = set()
        self.sessions = Sessions(self)

    def _url(self, path: str) -> str:
        return f"{self._base_url}{path}"

    def close(self) -> None:
        """Close local streams and connections, leaving remote sessions running.

        A supplied http_client is also owned and closed by this client.
        """
        for stream in tuple(self._streams):
            stream.close()
        self._http.close()


class Sessions:
    def __init__(self, client: Haas) -> None:
        self._client = client

    def create(self, *, archive: str | Path, harness: str = "opencode") -> "Session":
        client = self._client
        path = Path(archive)
        with path.open("rb") as source:
            response = client._http.post(
                client._url("/sessions"),
                params={"harness": harness},
                headers={
                    "content-type": "application/gzip",
                    "content-length": str(path.stat().st_size),
                },
                content=iter(lambda: source.read(64 * 1024), b""),
                timeout=client._timeout,
            )
        response.raise_for_status()
        data = response.json()
        return Session(client, data["session_id"], data["thread_id"])


class Session:
    def __init__(self, client: Haas, session_id: str, thread_id: str) -> None:
        self._client = client
        self.id = session_id
        self.thread_id = thread_id
        self._cursor = 0
        self._stream: EventStream | None = None
        self._stopped = False

    @property
    def cursor(self) -> int:
        """Last batch delivered by this handle, not a processing acknowledgement."""
        return self._cursor

    def _thread_path(self, suffix: str) -> str:
        return f"/threads/{quote(self.thread_id, safe='')}/{suffix}"

    def send(self, message: str) -> None:
        if self._stopped:
            raise RuntimeError("Session has been stopped")

        client = self._client
        response = client._http.post(
            client._url(self._thread_path("messages")),
            json={"message": message},
            timeout=client._timeout,
        )
        response.raise_for_status()

    def listen(self, *, after: int | None = None) -> EventStream:
        """Open a blocking listener. Close it before opening another on this handle.

        Defaults to the last delivered cursor. Supplying after explicitly allows
        replay, including after stop. No automatic reconnection is performed.
        """
        if self._stream is not None:
            raise RuntimeError("Close the existing listener before listening again")
        cursor = self._cursor if after is None else after
        if type(cursor) is not int or cursor < 0:
            raise ValueError("after must be a nonnegative integer")

        client = self._client
        request = client._http.build_request(
            "GET",
            client._url(self._thread_path("events")),
            params={"after": cursor},
            headers={"accept": "text/event-stream"},
            timeout=httpx.Timeout(client._timeout, read=None),
        )
        response = client._http.send(request, stream=True)
        try:
            if not response.is_success:
                response.read()
            response.raise_for_status()
            content_type = response.headers.get("content-type", "").split(";", 1)[0]
            if content_type != "text/event-stream":
                raise ValueError("Expected a text/event-stream response")
        except Exception:
            response.close()
            raise

        stream = EventStream(response, self, cursor)
        self._stream = stream
        client._streams.add(stream)
        return stream

    def stop(self) -> None:
        """Stop remote resources, preserving history. Safe to call again."""
        if not self._stopped:
            client = self._client
            response = client._http.delete(
                client._url(f"/sessions/{quote(self.id, safe='')}"),
                timeout=client._timeout,
            )
            response.raise_for_status()
            self._stopped = True

        if self._stream is not None:
            self._stream.close()
