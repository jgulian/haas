"""Worker-owned turns and in-memory, cursor-addressable event history."""

import asyncio
from collections.abc import AsyncGenerator
from dataclasses import dataclass, field
import threading
from src.shared.models import SessionEvent
from .harnesses.base import Harness, HarnessEvent, SessionBusy, SessionNotFound


@dataclass
class Session:
    events: list[SessionEvent] = field(default_factory=list)
    busy: bool = False
    deleted: bool = False
    thread: threading.Thread | None = None


class Sessions:
    def __init__(self, harness: Harness):
        self.harness = harness
        self._sessions: dict[str, Session] = {}
        self._lock = threading.RLock()

    def _get(self, session_id: str) -> Session:
        if session_id not in self._sessions:
            raise SessionNotFound(session_id)
        return self._sessions[session_id]

    def create(self, session_id: str) -> None:
        with self._lock:
            self.harness.create_session(session_id)
            self._sessions.setdefault(session_id, Session())

    def send(self, session_id: str, message: str) -> None:
        with self._lock:
            session = self._get(session_id)
            if session.busy:
                raise SessionBusy(session_id)
            stream = self.harness.send_message(session_id, message)
            session.busy = True

            def run():
                terminal = None
                try:
                    for event in stream:
                        if event.type in ("done", "error"):
                            terminal = event
                            break
                        with self._lock:
                            if session.deleted:
                                return
                            session.events.append(
                                SessionEvent(
                                    id=len(session.events) + 1,
                                    type=event.type,
                                    session_id=session_id,
                                    data=event.data,
                                )
                            )
                except Exception as error:
                    terminal = HarnessEvent(
                        "error", session_id, {"message": str(error)}
                    )
                finally:
                    try:
                        stream.close()
                    finally:
                        with self._lock:
                            session.busy = False
                            if not session.deleted:
                                session.events.append(
                                    SessionEvent(
                                        id=len(session.events) + 1,
                                        type="turn.done"
                                        if terminal and terminal.type == "done"
                                        else "error",
                                        session_id=session_id,
                                        data=terminal.data
                                        if terminal
                                        else {
                                            "message": "Turn ended without completion"
                                        },
                                    )
                                )

            session.thread = threading.Thread(target=run, daemon=True)
            session.thread.start()

    def listen(
        self, session_id: str, after: int
    ) -> AsyncGenerator[SessionEvent | None]:
        with self._lock:
            session = self._get(session_id)
            if after < 0 or after > len(session.events):
                raise ValueError("Event cursor is outside this session's history")

        async def events():
            cursor = after
            idle = 0
            while True:
                with self._lock:
                    if session.deleted:
                        return
                    batch = session.events[cursor:]
                for event in batch:
                    cursor = event.id
                    yield event
                idle += 1
                if idle == 20:
                    yield None  # Let disconnected HTTP relays notice their client left.
                    idle = 0
                await asyncio.sleep(0.05)

        return events()

    def delete(self, session_id: str) -> None:
        with self._lock:
            session = self._get(session_id)
            self.harness.delete_session(session_id)
            session.deleted = True
            del self._sessions[session_id]
        if session.thread is not None:
            session.thread.join(timeout=5)

    def close(self) -> None:
        for session_id in list(self._sessions):
            self.delete(session_id)
