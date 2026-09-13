"""Workers register once; lookup returns the first registration for a role."""

from threading import Lock
from fastapi import APIRouter, FastAPI, Response
from .base import Worker, WorkerDiscovery, WorkerRole


class RegistrationDiscovery(WorkerDiscovery):
    def __init__(self) -> None:
        self._workers: dict[str, Worker] = {}
        self._lock = Lock()

    def register(self, worker: Worker) -> str:
        with self._lock:
            worker_id = str(worker.url)
            self._workers[worker_id] = worker
            return worker_id

    # we will need a better way to do this get worker with load balanacing.
    def get_worker(self, role: WorkerRole) -> str | None:
        with self._lock:
            return next(
                (
                    worker_id
                    for worker_id, worker in self._workers.items()
                    if worker.role == role
                ),
                None,
            )

    def get_worker_url(self, worker_id: str) -> str:
        with self._lock:
            return str(self._workers[worker_id].url)

    def install_routes(self, application: FastAPI) -> None:
        router = APIRouter(prefix="/internal/workers", tags=["discovery"])

        @router.post(
            "/register",
            status_code=204,
            response_class=Response,
            operation_id="register_worker",
        )
        def register(worker: Worker):
            self.register(worker)
            return Response(status_code=204)

        application.include_router(router)
