"""Contracts for the API skeleton; no worker or model services are started."""

import unittest
from fastapi.testclient import TestClient
from src.coordinator.api import create_app as coordinator_app
from src.executor_worker.api import create_app as executor_app
from src.harness_worker.api import create_app as harness_app


class APIContractTests(unittest.TestCase):
    def test_all_endpoints_are_explicit_stubs(self):
        cases = [
            (
                coordinator_app,
                "POST",
                "/workspaces",
                {
                    "files": {
                        "archive": (
                            "workspace.tar.gz",
                            b"placeholder",
                            "application/gzip",
                        )
                    }
                },
            ),
            (
                coordinator_app,
                "POST",
                "/sessions/s/messages",
                {"json": {"message": "hello"}},
            ),
            (coordinator_app, "DELETE", "/workspaces/s", {}),
            (
                coordinator_app,
                "POST",
                "/internal/sessions/s/llm",
                {"json": {"messages": [{"role": "user", "content": "hello"}]}},
            ),
            (
                coordinator_app,
                "POST",
                "/internal/sessions/s/tools",
                {"json": {"tool_data": {"arbitrary": "payload"}}},
            ),
            (
                executor_app,
                "PUT",
                "/workspaces/s",
                {
                    "files": {
                        "archive": (
                            "workspace.tar.gz",
                            b"placeholder",
                            "application/gzip",
                        )
                    }
                },
            ),
            (
                executor_app,
                "POST",
                "/sessions/s/tools",
                {"json": {"tool_data": {"arbitrary": "payload"}}},
            ),
            (harness_app, "PUT", "/workspaces/s", {}),
            (
                harness_app,
                "POST",
                "/sessions/s/messages",
                {"json": {"message": "hello"}},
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

    def test_validation_and_old_routes_removed(self):
        for factory in (coordinator_app, executor_app, harness_app):
            with TestClient(factory()) as client:
                for path in (
                    "/sessions",
                    "/prompts",
                    "/workers/register",
                    "/execute",
                    "/metadata",
                    "/callbacks/h/execute",
                ):
                    self.assertEqual(client.post(path, json={}).status_code, 404)
        with TestClient(coordinator_app()) as client:
            self.assertEqual(client.post("/workspaces").status_code, 422)
            self.assertEqual(
                client.post("/sessions/s/messages", json={}).status_code, 422
            )
            self.assertEqual(
                client.post(
                    "/internal/sessions/s/llm", json={"messages": "bad"}
                ).status_code,
                422,
            )
        with TestClient(executor_app()) as client:
            self.assertEqual(client.put("/workspaces/s").status_code, 422)
            self.assertEqual(
                client.post("/sessions/s/tools", json={"tool_data": "bad"}).status_code,
                422,
            )

    def test_openapi_describes_uploads_streams_and_success_shapes(self):
        for factory, count in [
            (coordinator_app, 5),
            (executor_app, 2),
            (harness_app, 2),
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
                        if path.endswith(("/messages", "/llm", "/tools")):
                            self.assertEqual(
                                set(operation["responses"]["200"]["content"]),
                                {"text/event-stream"},
                            )
                        if (
                            "requestBody" in operation
                            and "multipart/form-data"
                            in operation["requestBody"]["content"]
                        ):
                            ref = operation["requestBody"]["content"][
                                "multipart/form-data"
                            ]["schema"]["$ref"].split("/")[-1]
                            self.assertEqual(
                                schema["components"]["schemas"][ref]["properties"][
                                    "archive"
                                ]["contentMediaType"],
                                "application/octet-stream",
                            )
                self.assertNotIn("ReadCall", schema["components"]["schemas"])
        schema = coordinator_app().openapi()
        self.assertIn("201", schema["paths"]["/workspaces"]["post"]["responses"])
        self.assertIn(
            "204", schema["paths"]["/workspaces/{session_id}"]["delete"]["responses"]
        )


if __name__ == "__main__":
    unittest.main()
