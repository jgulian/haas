"""Keep one executor alive for the lifetime of each session."""

from dataclasses import dataclass
from threading import Lock
from src.shared.models import (
    BwrapOptions,
    MockOptions,
    ExecutorOptions,
    WorkspaceCreate,
)
from .executors import Executor
from .executors.bwrap import BwrapExecutor
from .executors.mock import MockExecutor
from .config import ExecutorConfig


@dataclass(frozen=True)
class Session:
    options: ExecutorOptions
    executor: Executor
    repository_url: str | None


class ExecutorSessions:
    def __init__(self, config: ExecutorConfig):
        self._config = config
        self._sessions: dict[str, Session] = {}
        self._lock = Lock()

    def _create_executor(self, session_id: str, options: ExecutorOptions) -> Executor:
        if isinstance(options, BwrapOptions):
            return BwrapExecutor(session_id, self._config.workspaces_dir)
        if isinstance(options, MockOptions):
            return MockExecutor(session_id, str(options.address))
        raise NotImplementedError("Docker executor support is not implemented")

    def create(self, session_id: str, body: WorkspaceCreate) -> None:
        if body.executor.type == "docker":
            raise NotImplementedError("Docker executor support is not implemented")

        with self._lock:
            existing = self._sessions.get(session_id)
            if existing is not None:
                if (
                    existing.options != body.executor
                    or existing.repository_url != body.repository_url
                ):
                    raise ValueError(
                        "Session already exists with different workspace settings"
                    )
                return

            executor = self._create_executor(session_id, body.executor)
            executor.create_workspace(body.repository_url)
            self._sessions[session_id] = Session(
                options=body.executor.model_copy(deep=True),
                executor=executor,
                repository_url=body.repository_url,
            )

    def get(self, session_id: str) -> Executor:
        with self._lock:
            return self._sessions[session_id].executor

    def delete(self, session_id: str) -> None:
        with self._lock:
            session = self._sessions[session_id]
            session.executor.delete_workspace()
            del self._sessions[session_id]
