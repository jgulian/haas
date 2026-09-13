from abc import ABC, abstractmethod
from typing import Literal
from fastapi import FastAPI
from pydantic import BaseModel, ConfigDict, HttpUrl

WorkerRole = Literal["harness", "executor"]


class Worker(BaseModel):
    model_config = ConfigDict(frozen=True)

    role: WorkerRole
    url: HttpUrl


class WorkerDiscovery(ABC):
    def install_routes(self, application: FastAPI) -> None:
        """Attach routes needed by this backend, if any."""

    @abstractmethod
    def get_worker(self, role: WorkerRole) -> str | None:
        """Return a worker ID for this role, or None if none is available."""
        raise NotImplementedError

    @abstractmethod
    def get_worker_url(self, worker_id: str) -> str:
        """Resolve a worker ID to its URL; raise KeyError for an unknown ID."""
        raise NotImplementedError
