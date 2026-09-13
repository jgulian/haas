"""OpenCode session management and SSE translation."""

from collections.abc import Generator, Iterator
from dataclasses import dataclass
import json
import threading
import requests
from ..base import Harness, HarnessEvent, SessionBusy, SessionNotFound
from .runtime import OpenCodeRuntime


def events(response: requests.Response) -> Iterator[dict]:
    """Parse SSE data records; transport chunks need not align with events."""
    data: list[str] = []
    for raw_line in response.iter_lines(chunk_size=1, decode_unicode=False):
        line = raw_line.decode("utf-8")
        if not line:
            if data:
                yield json.loads("\n".join(data))
                data.clear()
        elif line.startswith("data:"):
            data.append(line[5:].removeprefix(" "))


@dataclass
class Session:
    remote_id: str
    busy: bool = False


class OpenCodeHarness(Harness):
    def __init__(self, runtime: OpenCodeRuntime):
        self.runtime = runtime
        self._sessions: dict[str, Session] = {}
        self._lock = threading.RLock()

    def start(self) -> None:
        self.runtime.start()

    def stop(self) -> None:
        self.runtime.stop()
        with self._lock:
            self._sessions.clear()

    def _url(self, path: str) -> str:
        if self.runtime.url is None:
            raise RuntimeError("OpenCode runtime is not started")
        return f"{self.runtime.url}{path}"

    def _session(self, session_id: str) -> Session:
        try:
            return self._sessions[session_id]
        except KeyError:
            raise SessionNotFound(session_id) from None

    def create_session(self, session_id: str) -> None:
        with self._lock:
            if session_id in self._sessions:
                return
            response = requests.post(
                self._url("/session"),
                json={"metadata": {"haas_session_id": session_id}},
                timeout=30,
            )
            response.raise_for_status()
            self._sessions[session_id] = Session(remote_id=response.json()["id"])

    def send_message(
        self, session_id: str, message: str
    ) -> Generator[HarnessEvent, None, None]:
        # Report missing/busy sessions before the API opens its response stream.
        with self._lock:
            session = self._session(session_id)
            if session.busy:
                raise SessionBusy(session_id)

        def stream():
            finished = False
            claimed = False
            try:
                # An iterator closed before its first read must not reserve a session.
                with self._lock:
                    session = self._session(session_id)
                    if session.busy:
                        raise SessionBusy(session_id)
                    session.busy = True
                    claimed = True

                with requests.get(
                    self._url("/event"), stream=True, timeout=(5, 60)
                ) as response:
                    response.raise_for_status()
                    incoming = events(response)
                    # Subscribe before submitting, or the first deltas could be missed.
                    connected = next(incoming, None)
                    if connected is None or connected.get("type") != "server.connected":
                        raise RuntimeError(
                            "OpenCode event subscription did not connect"
                        )

                    prompt = requests.post(
                        self._url(f"/session/{session.remote_id}/prompt_async"),
                        json={"parts": [{"type": "text", "text": message}]},
                        timeout=30,
                    )
                    prompt.raise_for_status()

                    for event in incoming:
                        properties = event.get("properties", {})
                        remote_id = (
                            properties.get("sessionID")
                            or properties.get("info", {}).get("sessionID")
                            or properties.get("part", {}).get("sessionID")
                        )
                        if remote_id != session.remote_id:
                            continue

                        kind = event["type"]
                        if kind == "session.error":
                            yield HarnessEvent("error", session_id, properties)
                            return
                        if kind == "session.idle" or (
                            kind == "session.status"
                            and properties.get("status", {}).get("type") == "idle"
                        ):
                            finished = True
                            yield HarnessEvent("done", session_id, {})
                            return
                        yield HarnessEvent(kind, session_id, properties)

                    raise RuntimeError(
                        "OpenCode event stream ended before the session finished"
                    )
            except (
                requests.RequestException,
                ValueError,
                RuntimeError,
                SessionNotFound,
            ) as error:
                yield HarnessEvent("error", session_id, {"message": str(error)})
            finally:
                if claimed and not finished and self.runtime.url is not None:
                    try:
                        requests.post(
                            self._url(f"/session/{session.remote_id}/abort"), timeout=5
                        ).raise_for_status()
                    except requests.RequestException:
                        pass
                if claimed:
                    with self._lock:
                        session.busy = False

        return stream()

    def delete_session(self, session_id: str) -> None:
        with self._lock:
            session = self._session(session_id)
            response = requests.post(
                self._url(f"/session/{session.remote_id}/abort"), timeout=30
            )
            response.raise_for_status()
            response = requests.delete(
                self._url(f"/session/{session.remote_id}"), timeout=30
            )
            response.raise_for_status()
            del self._sessions[session_id]
