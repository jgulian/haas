from dataclasses import dataclass
from threading import Lock
from .base import Database


@dataclass
class Session:
    """Session state stored by the in-memory database."""

    harness_worker_id: str
    executor_worker_id: str
    model: str
    small_model: str


class MemoryDatabase(Database):
    def __init__(self) -> None:
        self.sessions: dict[int, Session] = {}
        self._next_id = 1
        self._lock = Lock()

    def add_session(self, session: Session) -> int:
        with self._lock:
            session_id = self._next_id
            self._next_id += 1
            self.sessions[session_id] = session
            return session_id

    def get_session(self, session_id: int) -> Session:
        with self._lock:
            return self.sessions[session_id]

    def delete_session(self, session_id: int) -> None:
        with self._lock:
            del self.sessions[session_id]
