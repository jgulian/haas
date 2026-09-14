"""Executor selection, real Git cloning, and forwarding to another worker."""

from src.shared.server import serve
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import Mock, patch
from fastapi.responses import JSONResponse, StreamingResponse
from fastapi.testclient import TestClient
from src.coordinator.api import create_app as coordinator_app
from src.coordinator.database import MemoryDatabase
from src.coordinator.discovery import RegistrationDiscovery
from src.coordinator.routers.llm import LLMConfig
from src.executor_worker.api import create_app
from src.executor_worker.executors.bwrap import BwrapExecutor
from src.executor_worker.executors.mock import MockExecutor
from src.executor_worker.sessions import ExecutorSessions
from src.executor_worker.config import ExecutorConfig


class ExecutorTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.sessions = ExecutorSessions(ExecutorConfig(self.root / "workspaces"))
        self.client = TestClient(create_app(self.sessions))
        self.client.__enter__()
        self.addCleanup(self.client.__exit__, None, None, None)

    def repository(self):
        repo = self.root / "source"
        repo.mkdir()
        (repo / "hello.txt").write_text("cloned contents")
        subprocess.run(["git", "init", str(repo)], check=True, capture_output=True)
        subprocess.run(
            ["git", "-C", str(repo), "add", "."], check=True, capture_output=True
        )
        subprocess.run(
            [
                "git",
                "-C",
                str(repo),
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.com",
                "-c",
                "commit.gpgsign=false",
                "commit",
                "-m",
                "test",
            ],
            check=True,
            capture_output=True,
        )
        return repo.as_uri()

    def test_empty_and_cloned_workspaces_have_independent_lifetimes(self):
        self.assertEqual(self.client.put("/workspaces/1", json={}).status_code, 204)
        repository_url = self.repository()
        self.assertEqual(
            self.client.put(
                "/workspaces/2", json={"repository_url": repository_url}
            ).status_code,
            204,
        )
        first = self.client.get("/sessions/1/metadata").json()
        second = self.client.get("/sessions/2/metadata").json()
        self.assertNotEqual(first["directory"], second["directory"])
        self.assertIs(self.sessions.get("1"), self.sessions.get("1"))
        self.assertIsNot(self.sessions.get("1"), self.sessions.get("2"))
        self.assertFalse(first["is_git_repo"])
        self.assertTrue(second["is_git_repo"])
        self.assertEqual(
            (Path(second["directory"]) / "hello.txt").read_text(), "cloned contents"
        )
        self.assertEqual(
            self.client.put(
                "/workspaces/2", json={"repository_url": repository_url}
            ).status_code,
            204,
        )
        self.assertEqual(self.client.get("/sessions/2/metadata").json(), second)
        self.assertEqual(self.client.put("/workspaces/2", json={}).status_code, 409)
        self.assertEqual(
            self.client.post(
                "/sessions/1/tools", json={"tool_data": {"tool": "bash"}}
            ).status_code,
            501,
        )
        self.assertEqual(self.client.delete("/workspaces/1").status_code, 204)
        self.assertFalse(Path(first["directory"]).exists())
        self.assertTrue(Path(second["directory"]).exists())
        self.assertEqual(self.client.get("/sessions/1/metadata").status_code, 404)
        self.assertEqual(
            self.client.post("/sessions/1/tools", json={"tool_data": {}}).status_code,
            404,
        )

    def test_session_reuses_its_executor_across_requests(self):
        instances = []

        def factory(session_id, workspaces_dir):
            executor = BwrapExecutor(session_id, workspaces_dir)
            instances.append(executor)
            return executor

        with (
            patch("src.executor_worker.sessions.BwrapExecutor", side_effect=factory),
            TestClient(
                create_app(ExecutorSessions(ExecutorConfig(self.root / "per-session")))
            ) as client,
        ):
            self.assertEqual(client.put("/workspaces/1", json={}).status_code, 204)
            first = client.get("/sessions/1/metadata").json()
            (Path(first["directory"]) / "persist.txt").write_text("persisted")
            second = client.get("/sessions/1/metadata").json()
            self.assertEqual(first["directory"], second["directory"])
            self.assertEqual(
                (Path(second["directory"]) / "persist.txt").read_text(), "persisted"
            )
            self.assertEqual(
                client.post("/sessions/1/tools", json={"tool_data": {}}).status_code,
                501,
            )
            self.assertEqual(client.delete("/workspaces/1").status_code, 204)
        self.assertEqual(len(instances), 1)
        self.assertEqual(len({id(instance) for instance in instances}), 1)
        self.assertFalse(Path(first["directory"]).exists())

    def test_docker_options_are_rejected_before_any_creation(self):
        factory = Mock()
        with (
            patch("src.executor_worker.sessions.MockExecutor", factory),
            TestClient(
                create_app(ExecutorSessions(ExecutorConfig(self.root / "workspaces")))
            ) as client,
        ):
            for image_hash in ("sha256:abc", "sha256:def"):
                self.assertEqual(
                    client.put(
                        "/workspaces/1",
                        json={"executor": {"type": "docker", "image_hash": image_hash}},
                    ).status_code,
                    501,
                )
        factory.assert_not_called()
        database = MemoryDatabase()
        with TestClient(
            coordinator_app(
                database, RegistrationDiscovery(), LLMConfig("http://provider/v1", None)
            )
        ) as client:
            with patch("requests.put") as put:
                response = client.post(
                    "/sessions",
                    json={
                        "model": "m",
                        "executor": {"type": "docker", "image_hash": "sha256:abc"},
                    },
                )
            self.assertEqual(response.status_code, 501)
            put.assert_not_called()
            self.assertEqual(database.sessions, {})

    def test_executor_options_are_validated_and_passed_per_session(self):
        factory = Mock()
        with (
            patch("src.executor_worker.sessions.MockExecutor", factory),
            TestClient(
                create_app(ExecutorSessions(ExecutorConfig(self.root / "workspaces")))
            ) as client,
        ):
            for index, address in enumerate(
                ("http://worker-one:8000", "http://worker-two:9000"), start=1
            ):
                response = client.put(
                    f"/workspaces/{index}",
                    json={"executor": {"type": "mock", "address": address}},
                )
                self.assertEqual(response.status_code, 204)
                self.assertEqual(factory.call_args.args[0], str(index))
                self.assertEqual(factory.call_args.args[1], address + "/")
            factory.reset_mock()
            for options in (
                {"type": "mock"},
                {"type": "mock", "address": "invalid"},
                {"type": "docker"},
                {"type": "bwrap", "address": "http://unused"},
            ):
                self.assertEqual(
                    client.put("/workspaces/3", json={"executor": options}).status_code,
                    422,
                )
            self.assertEqual(
                client.put(
                    "/workspaces/3",
                    json={"executor": {"type": "docker", "image_hash": "sha256:abc"}},
                ).status_code,
                501,
            )
            factory.assert_not_called()

    def test_failed_clone_leaves_no_session_or_partial_directory(self):
        response = self.client.put(
            "/workspaces/1", json={"repository_url": (self.root / "missing").as_uri()}
        )
        self.assertEqual(response.status_code, 502)
        self.assertEqual(self.client.get("/sessions/1/metadata").status_code, 404)
        self.assertEqual(list((self.root / "workspaces").iterdir()), [])
        self.assertEqual(self.client.put("/workspaces/1", json={}).status_code, 204)

    def test_mock_forwards_creation_metadata_tools_and_deletion(self):
        calls = []

        class TestExecutor(BwrapExecutor):
            def execute_tool(self, body):
                if self.workspace.parent.name == "local":
                    return super().execute_tool(body)
                calls.append(body.tool_data)
                if body.tool_data.get("stream"):
                    return StreamingResponse(
                        iter([b'data: {"output":"hello"}\n\n']),
                        media_type="text/event-stream",
                    )
                return JSONResponse({"output": "hello"})

        remote_sessions = ExecutorSessions(ExecutorConfig(self.root / "remote"))
        with (
            patch("src.executor_worker.sessions.BwrapExecutor", TestExecutor),
            serve(create_app(remote_sessions)) as url,
        ):
            sessions = ExecutorSessions(ExecutorConfig(self.root / "local"))
            with TestClient(create_app(sessions)) as client:
                repo = self.repository()
                self.assertEqual(
                    client.put(
                        "/workspaces/1",
                        json={
                            "executor": {"type": "mock", "address": url},
                            "repository_url": repo,
                        },
                    ).status_code,
                    204,
                )
                self.assertEqual(
                    client.put(
                        "/workspaces/2", json={"executor": {"type": "bwrap"}}
                    ).status_code,
                    204,
                )
                metadata = client.get("/sessions/1/metadata").json()
                self.assertEqual(
                    (Path(metadata["directory"]) / "hello.txt").read_text(),
                    "cloned contents",
                )
                self.assertIsInstance(sessions.get("1"), MockExecutor)
                self.assertIsInstance(sessions.get("2"), BwrapExecutor)
                payload = {
                    "tool": "read",
                    "args": {"filePath": "hello.txt"},
                    "call_id": "c",
                    "message_id": "m",
                }
                response = client.post("/sessions/1/tools", json={"tool_data": payload})
                self.assertEqual(response.json(), {"output": "hello"})
                self.assertEqual(calls[-1], payload)
                response = client.post(
                    "/sessions/1/tools", json={"tool_data": {"stream": True}}
                )
                self.assertEqual(response.content, b'data: {"output":"hello"}\n\n')
                self.assertEqual(
                    client.post(
                        "/sessions/2/tools", json={"tool_data": payload}
                    ).status_code,
                    501,
                )
                self.assertEqual(client.delete("/workspaces/1").status_code, 204)
                self.assertFalse(Path(metadata["directory"]).exists())
                with self.assertRaises(KeyError):
                    remote_sessions.get("1")
