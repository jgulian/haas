from src.coordinator.routers.llm import LLMConfig
import unittest
from pydantic import HttpUrl
from fastapi.testclient import TestClient
from src.coordinator.api import create_app
from src.coordinator.database import MemoryDatabase
from src.coordinator.discovery import (
    RegistrationDiscovery,
    Worker,
    WorkerDiscovery,
    WorkerRole,
)


class DiscoveryTests(unittest.TestCase):
    def test_registration_and_lookup(self):
        discovery = RegistrationDiscovery()
        self.assertIsNone(discovery.get_worker("harness"))
        first = Worker(role="harness", url=HttpUrl("http://127.0.0.1:9001"))
        second = Worker(role="harness", url=HttpUrl("http://127.0.0.1:9002"))
        executor = Worker(role="executor", url=HttpUrl("http://127.0.0.1:9003"))
        for worker in (first, second, first, executor):
            discovery.register(worker)
        self.assertEqual(discovery.get_worker("harness"), str(first.url))
        self.assertEqual(discovery.get_worker("executor"), str(executor.url))
        self.assertEqual(discovery.get_worker_url(str(first.url)), str(first.url))
        with self.assertRaises(KeyError):
            discovery.get_worker_url("unknown")
        self.assertIsNone(RegistrationDiscovery().get_worker("harness"))

    def test_registration_backend_installs_its_route(self):
        discovery = RegistrationDiscovery()
        application = create_app(
            MemoryDatabase(),
            discovery,
            LLMConfig("http://provider/v1", None),
        )
        with TestClient(application) as client:
            self.assertIn(
                "/internal/workers/register",
                client.get("/openapi.json").json()["paths"],
            )
            worker = {"role": "executor", "url": "http://127.0.0.1:9010"}
            for _ in range(2):
                response = client.post("/internal/workers/register", json=worker)
                self.assertEqual(response.status_code, 204)
                self.assertEqual(response.content, b"")
            self.assertEqual(
                discovery.get_worker("executor"), str(Worker.model_validate(worker).url)
            )
            self.assertEqual(
                client.post(
                    "/internal/workers/register", json={"role": "invalid", "url": "bad"}
                ).status_code,
                422,
            )

    def test_other_backend_needs_no_registration(self):
        class FixedDiscovery(WorkerDiscovery):
            def get_worker(self, role: WorkerRole) -> str | None:
                return f"worker-{role}"

            def get_worker_url(self, worker_id: str) -> str:
                return "http://127.0.0.1:9020"

        discovery = FixedDiscovery()
        application = create_app(
            MemoryDatabase(),
            discovery,
            LLMConfig("http://provider/v1", None),
        )
        self.assertIs(application.state.discovery, discovery)
        with TestClient(application) as client:
            self.assertEqual(
                client.post("/internal/workers/register", json={}).status_code, 404
            )


if __name__ == "__main__":
    unittest.main()
