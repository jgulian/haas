from src.coordinator.routers.llm import LLMConfig

"""Contracts for the API skeleton; no worker or model services are started."""

import unittest
from unittest.mock import Mock, patch
import requests
from pydantic import HttpUrl
from concurrent.futures import ThreadPoolExecutor
from src.coordinator.database import MemoryDatabase, Session
from src.coordinator.discovery import RegistrationDiscovery, Worker, WorkerDiscovery
from fastapi.testclient import TestClient
from src.coordinator.api import create_app as coordinator_app
from src.executor_worker.api import create_app as executor_app
from src.harness_worker.api import create_app as create_harness_app
from src.harness_worker.harnesses.base import Harness


def worker_response(url, **kwargs):
    return Mock(status_code=204)


def coordinator_test_app():
    return coordinator_app(
        MemoryDatabase(),
        RegistrationDiscovery(),
        LLMConfig("http://provider/v1", None),
    )


def harness_app():
    return create_harness_app(Mock(spec=Harness))


class APIContractTests(unittest.TestCase):
    def test_remaining_endpoints_are_explicit_stubs(self):
        cases = [
            (
                coordinator_test_app,
                "POST",
                "/sessions/s/messages",
                {"json": {"message": "hello"}},
            ),
            (coordinator_test_app, "DELETE", "/sessions/s", {}),
            (
                executor_app,
                "PUT",
                "/workspaces/s",
                {"json": {"repository_url": "https://github.com/example/project.git"}},
            ),
            (
                executor_app,
                "POST",
                "/sessions/s/tools",
                {"json": {"tool_data": {"arbitrary": "payload"}}},
            ),
        ]
        for factory, method, path, kwargs in cases:
            with (
                self.subTest(service=factory.__module__, path=path),
                TestClient(factory()) as client,
            ):
                response = client.request(method, path, **kwargs)
                self.assertEqual(response.status_code, 501)
                self.assertIn("not implemented", response.json()["detail"])

    def test_session_creation_selects_models_for_each_session(self):
        database = MemoryDatabase()
        discovery = RegistrationDiscovery()
        discovery.register(Worker(role="harness", url=HttpUrl("http://harness")))
        discovery.register(Worker(role="executor", url=HttpUrl("http://executor")))
        with TestClient(
            coordinator_app(database, discovery, LLMConfig("http://provider/v1", None))
        ) as client:
            for payload, expected in [
                ({"model": "model-a"}, {"main": "model-a", "small": "model-a"}),
                (
                    {"model": "model-b", "small_model": "model-c"},
                    {"main": "model-b", "small": "model-c"},
                ),
            ]:
                with patch("requests.put", side_effect=worker_response) as put:
                    created = client.post("/sessions", json=payload)
                self.assertEqual(created.status_code, 201)
                session_id = created.json()["session_id"]
                session = database.get_session(int(session_id))
                self.assertEqual(session.model, expected["main"])
                self.assertEqual(session.small_model, expected["small"])
                self.assertEqual(
                    put.call_args_list[0].kwargs["json"], {"repository_url": None}
                )
                for alias, provider_model in expected.items():
                    upstream = Mock(
                        status_code=200, headers={"Content-Type": "application/json"}
                    )
                    upstream.iter_content.return_value = iter([b"{}"])
                    with patch("requests.post", return_value=upstream) as post:
                        response = client.post(
                            "/internal/llm/v1/chat/completions",
                            json={"model": alias, "messages": []},
                            headers={"X-HaaS-Session-ID": session_id},
                        )
                    self.assertEqual(response.status_code, 200)
                    self.assertEqual(
                        post.call_args.kwargs["json"]["model"], provider_model
                    )
                    self.assertEqual(
                        post.call_args.args[0], "http://provider/v1/chat/completions"
                    )
            with patch("requests.put") as put:
                for invalid in ({}, {"model": ""}, {"model": "m", "small_model": ""}):
                    self.assertEqual(
                        client.post("/sessions", json=invalid).status_code, 422
                    )
                put.assert_not_called()
            self.assertEqual(
                client.post("/workspaces", json={"model": "m"}).status_code, 404
            )
            self.assertEqual(client.delete("/workspaces/1").status_code, 404)

    def test_workspace_setup_stores_sessions_with_unique_ids(self):
        database = MemoryDatabase()
        discovery = RegistrationDiscovery()
        discovery.register(Worker(role="harness", url=HttpUrl("http://harness")))
        discovery.register(Worker(role="executor", url=HttpUrl("http://executor")))
        with (
            TestClient(
                coordinator_app(
                    database,
                    discovery,
                    LLMConfig("http://provider/v1", None),
                )
            ) as client,
            patch(
                "src.coordinator.api.requests.put", side_effect=worker_response
            ) as put,
        ):

            def create(_):
                response = client.post(
                    "/sessions",
                    json={
                        "repository_url": "https://github.com/example/project.git",
                        "model": "provider-main",
                    },
                )
                self.assertEqual(response.status_code, 201)
                return response.json()["session_id"]

            self.assertEqual(create(0), "1")
            self.assertEqual(create(0), "2")
            with ThreadPoolExecutor(max_workers=4) as pool:
                ids = list(pool.map(create, range(8)))
            self.assertEqual({int(value) for value in ids}, set(range(3, 11)))
        self.assertEqual(put.call_count, 20)
        self.assertTrue(
            all(
                s.harness_worker_id == "http://harness/"
                and s.executor_worker_id == "http://executor/"
                for s in database.sessions.values()
            )
        )
        self.assertEqual(set(database.sessions), set(range(1, 11)))
        self.assertTrue(
            all(isinstance(session, Session) for session in database.sessions.values())
        )
        self.assertEqual(
            len({id(session) for session in database.sessions.values()}), 10
        )

    def test_setup_forwards_repository_url_and_stops_on_failure(self):
        database = MemoryDatabase()
        discovery = RegistrationDiscovery()
        discovery.register(Worker(role="harness", url=HttpUrl("http://harness")))
        discovery.register(Worker(role="executor", url=HttpUrl("http://executor")))
        calls = []

        def put(url, **kwargs):
            calls.append(url)
            if url.startswith("http://executor/"):
                self.assertEqual(kwargs["json"], {"repository_url": repository_url})
            else:
                self.assertNotIn("json", kwargs)
            return worker_response(url)

        with TestClient(
            coordinator_app(
                database,
                discovery,
                LLMConfig("http://provider/v1", None),
            )
        ) as client:
            for index, repository_url in enumerate(
                [
                    "https://github.com/example/project.git",
                    "ssh://git@github.com/example/project.git",
                    "git@github.com:example/project.git",
                ],
                start=1,
            ):
                calls.clear()
                with (
                    self.subTest(repository_url=repository_url),
                    patch("src.coordinator.api.requests.put", side_effect=put),
                ):
                    response = client.post(
                        "/sessions",
                        json={
                            "repository_url": repository_url,
                            "model": "provider-main",
                        },
                    )
                self.assertEqual(response.status_code, 201)
                self.assertEqual(
                    calls,
                    [
                        f"http://executor/workspaces/{index}",
                        f"http://harness/workspaces/{index}",
                    ],
                )
            with patch(
                "src.coordinator.api.requests.put",
                side_effect=requests.ConnectionError("unavailable"),
            ) as send:
                response = client.post(
                    "/sessions",
                    json={
                        "repository_url": "https://github.com/example/project.git",
                        "model": "provider-main",
                    },
                )
            self.assertEqual(response.status_code, 502)
            self.assertEqual(send.call_count, 1)

    def test_setup_without_repository_url(self):
        discovery = RegistrationDiscovery()
        discovery.register(Worker(role="harness", url=HttpUrl("http://harness")))
        discovery.register(Worker(role="executor", url=HttpUrl("http://executor")))

        with TestClient(
            coordinator_app(
                MemoryDatabase(),
                discovery,
                LLMConfig("http://provider/v1", None),
            )
        ) as client:
            for payload in ({}, {"repository_url": None}):
                with (
                    self.subTest(payload=payload),
                    patch(
                        "src.coordinator.api.requests.put",
                        side_effect=worker_response,
                    ) as put,
                ):
                    response = client.post(
                        "/sessions", json={**payload, "model": "provider-main"}
                    )
                self.assertEqual(response.status_code, 201)
                self.assertEqual(
                    put.call_args_list[0].kwargs["json"], {"repository_url": None}
                )

        with TestClient(executor_app()) as client:
            self.assertEqual(client.put("/workspaces/s", json={}).status_code, 501)

    def test_setup_resolves_opaque_discovery_ids(self):
        database = MemoryDatabase()
        discovery = Mock(spec=WorkerDiscovery)
        discovery.get_worker.side_effect = {"harness": "h-1", "executor": "e-1"}.get
        discovery.get_worker_url.side_effect = {
            "h-1": "http://harness",
            "e-1": "http://executor",
        }.__getitem__
        with (
            TestClient(
                coordinator_app(
                    database,
                    discovery,
                    LLMConfig("http://provider/v1", None),
                )
            ) as client,
            patch(
                "src.coordinator.api.requests.put", side_effect=worker_response
            ) as put,
        ):
            response = client.post(
                "/sessions",
                json={
                    "repository_url": "https://github.com/example/project.git",
                    "model": "provider-main",
                },
            )
        self.assertEqual(response.status_code, 201)
        self.assertEqual(
            database.sessions[1],
            Session(
                harness_worker_id="h-1",
                executor_worker_id="e-1",
                model="provider-main",
                small_model="provider-main",
            ),
        )
        self.assertEqual(
            [call.args[0] for call in put.call_args_list],
            ["http://executor/workspaces/1", "http://harness/workspaces/1"],
        )

    def test_setup_requires_both_workers(self):
        database = MemoryDatabase()
        discovery = RegistrationDiscovery()
        with TestClient(
            coordinator_app(
                database,
                discovery,
                LLMConfig("http://provider/v1", None),
            )
        ) as client:
            for _ in range(2):
                with patch("src.coordinator.api.requests.put") as send:
                    response = client.post(
                        "/sessions",
                        json={
                            "repository_url": "https://github.com/example/project.git",
                            "model": "provider-main",
                        },
                    )
                self.assertEqual(response.status_code, 503)
                send.assert_not_called()
                self.assertEqual(database.sessions, {})
                discovery.register(
                    Worker(role="harness", url=HttpUrl("http://harness"))
                )

    def test_validation_and_old_routes_removed(self):
        for factory in (coordinator_test_app, executor_app, harness_app):
            with TestClient(factory()) as client:
                for path in (
                    "/prompts",
                    "/workers/register",
                    "/execute",
                    "/metadata",
                    "/callbacks/h/execute",
                    "/internal/sessions/s/llm",
                    "/internal/sessions/s/tools",
                ):
                    self.assertEqual(client.post(path, json={}).status_code, 404)
        with TestClient(coordinator_test_app()) as client:
            self.assertEqual(client.post("/sessions").status_code, 422)
            self.assertEqual(
                client.post("/sessions", json={"repository_url": ""}).status_code,
                422,
            )
            self.assertEqual(
                client.post("/sessions/s/messages", json={}).status_code, 422
            )
            self.assertEqual(
                client.post(
                    "/internal/llm/v1/chat/completions", json={"messages": "bad"}
                ).status_code,
                422,
            )
        with TestClient(executor_app()) as client:
            self.assertEqual(client.put("/workspaces/s").status_code, 422)
            self.assertEqual(
                client.post("/sessions/s/tools", json={"tool_data": "bad"}).status_code,
                422,
            )

    def test_openapi_describes_json_streams_and_success_shapes(self):
        for factory, count in [
            (coordinator_test_app, 7),
            (executor_app, 3),
            (harness_app, 3),
        ]:
            with TestClient(factory()) as client:
                self.assertEqual(client.get("/docs").status_code, 200)
                schema = client.get("/openapi.json").json()
                operations = [
                    operation
                    for path in schema["paths"].values()
                    for operation in path.values()
                ]
                self.assertEqual(len(operations), count)
                self.assertEqual(len({op["operationId"] for op in operations}), count)
                for path, methods in schema["paths"].items():
                    for operation in methods.values():
                        self.assertIn("501", operation["responses"])
                        if path in (
                            "/internal/tools",
                            "/internal/llm/v1/chat/completions",
                        ):
                            self.assertEqual(
                                set(operation["responses"]["200"]["content"]),
                                {"application/json", "text/event-stream"},
                            )
                        elif path.endswith(("/messages", "/tools")):
                            self.assertEqual(
                                set(operation["responses"]["200"]["content"]),
                                {"text/event-stream"},
                            )
                        if "requestBody" in operation:
                            self.assertEqual(
                                set(operation["requestBody"]["content"]),
                                {"application/json"},
                            )
                self.assertNotIn("ReadCall", schema["components"]["schemas"])
        schema = coordinator_test_app().openapi()
        self.assertIn("201", schema["paths"]["/sessions"]["post"]["responses"])
        self.assertIn(
            "204", schema["paths"]["/sessions/{session_id}"]["delete"]["responses"]
        )


if __name__ == "__main__":
    unittest.main()
