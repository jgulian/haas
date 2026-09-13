from abc import ABC, abstractmethod
from collections.abc import Generator
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class HarnessEvent:
    type: str
    session_id: str
    data: dict[str, Any]


class Harness(ABC):
    @abstractmethod
    def start(self) -> None:
        """Start the shared harness runtime."""
        raise NotImplementedError

    @abstractmethod
    def stop(self) -> None:
        """Stop the shared runtime and release local session state."""
        raise NotImplementedError

    @abstractmethod
    def create_session(self, session_id: str) -> None:
        """Create a session using the coordinator-assigned identity."""
        raise NotImplementedError

    @abstractmethod
    def send_message(
        self, session_id: str, message: str
    ) -> Generator[HarnessEvent, None, None]:
        """Stream events until completion; close the iterator to cancel."""
        raise NotImplementedError

    @abstractmethod
    def delete_session(self, session_id: str) -> None:
        """Abort active work and delete the session, keeping the runtime alive."""
        raise NotImplementedError


class SessionNotFound(KeyError):
    pass


class SessionBusy(RuntimeError):
    pass
