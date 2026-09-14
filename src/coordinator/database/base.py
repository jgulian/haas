from abc import ABC, abstractmethod
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .memory import Session


class Database(ABC):
    @abstractmethod
    def add_session(self, session: "Session") -> int:
        """Store a session and return its assigned ID."""
        raise NotImplementedError

    @abstractmethod
    def get_session(self, session_id: int) -> "Session":
        """Look up a coordinator-assigned ID; raise KeyError when unknown."""
        raise NotImplementedError

    @abstractmethod
    def delete_session(self, session_id: int) -> None:
        """Remove a session record; raise KeyError when unknown."""
        raise NotImplementedError
