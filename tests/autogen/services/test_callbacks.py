"""Callback identity, executor selection, and provider forwarding."""

import unittest
from unittest.mock import Mock, patch
import requests
from fastapi.testclient import TestClient
from pydantic import HttpUrl
from src.coordinator.api import create_app
from src.coordinator.database import MemoryDatabase, Session
from src.coordinator.discovery import RegistrationDiscovery, Worker
from src.coordinator.routers.llm import LLMConfig


def upstream(body=b"data: [DONE]\n\n", status=200, content_type="text/event-stream"):
    response = Mock(status_code=status, headers={"Content-Type": content_type})
    response.iter_content.return_value = iter([body[:5], body[5:]])
    return response


class CallbackTests(unittest.TestCase):
    def setUp(self):
        self.database = MemoryDatabase()
        discovery = RegistrationDiscovery()
        for index in (1, 2):
            worker_id = discovery.register(
                Worker(role="executor", url=HttpUrl(f"http://executor-{index}"))
            )
            session_id = self.database.add_session(
                Session("harness", worker_id, "provider-main", "provider-small")
            )
        self.client = TestClient(
            create_app(
                self.database,
                discovery,
                LLMConfig(
                    "http://provider/v1",
                    "provider-secret",
                ),
            )
        )
        self.client.__enter__()
        self.addCleanup(self.client.__exit__, None, None, None)

    def test_llm_preserves_full_body_stream_and_uses_coordinator_credentials(self):
        body = {
            "model": "main",
            "messages": [],
            "tools": [],
            "stream": True,
            "temperature": 0.5,
            "extra": {"opaque": True},
        }
        response = upstream()
        with patch(
            "src.coordinator.routers.llm.requests.post", return_value=response
        ) as post:
            result = self.client.post(
                "/internal/llm/v1/chat/completions",
                json=body,
                headers={
                    "X-HaaS-Agent": "compaction",
                    "X-HaaS-Session-ID": "2",
                    "Authorization": "Bearer worker-placeholder",
                },
            )
        self.assertEqual(result.content, b"data: [DONE]\n\n")
        self.assertEqual(
            post.call_args.kwargs["json"], {**body, "model": "provider-main"}
        )
        self.assertEqual(
            post.call_args.kwargs["headers"],
            {
                "Authorization": "Bearer provider-secret",
                "X-HaaS-Session-ID": "2",
                "X-HaaS-Agent": "compaction",
            },
        )
        self.assertEqual(post.call_args.args[0], "http://provider/v1/chat/completions")
        self.assertTrue(post.call_args.kwargs["stream"])
        response.close.assert_called()

    def test_small_model_routing_and_unknown_model_rejection(self):
        with patch("requests.post", return_value=upstream()) as post:
            result = self.client.post(
                "/internal/llm/v1/chat/completions",
                json={"model": "small"},
                headers={"X-HaaS-Agent": "build", "X-HaaS-Session-ID": "1"},
            )
            self.assertEqual(result.status_code, 200)
            self.assertEqual(post.call_args.kwargs["json"]["model"], "provider-small")
            post.reset_mock()
            result = self.client.post(
                "/internal/llm/v1/chat/completions",
                json={"model": "custom"},
                headers={"X-HaaS-Agent": "build", "X-HaaS-Session-ID": "1"},
            )
            self.assertEqual(result.status_code, 400)
            post.assert_not_called()

    def test_unknown_or_missing_identity_never_calls_upstream(self):
        with patch("requests.post") as post, patch("requests.get") as get:
            for headers, status in [
                ({}, 422),
                ({"X-HaaS-Agent": "build", "X-HaaS-Session-ID": "unknown"}, 404),
            ]:
                result = self.client.post(
                    "/internal/llm/v1/chat/completions",
                    json={"model": "main"},
                    headers=headers,
                )
                self.assertEqual(result.status_code, status)
            result = self.client.post(
                "/internal/tools",
                json={
                    "session_id": "unknown",
                    "message_id": "m",
                    "call_id": "c",
                    "origin": {"type": "local"},
                    "tool": "read",
                    "args": {},
                },
            )
            self.assertEqual(result.status_code, 404)
            post.assert_not_called()
            get.assert_not_called()

    def test_tool_routes_to_assigned_executor_with_coordinator_id(self):
        for index in (1, 2):
            body = {
                "session_id": str(index),
                "message_id": "m",
                "call_id": "c",
                "origin": {"type": "local"},
                "tool": "read",
                "args": {"filePath": "hello"},
            }
            response = upstream(b'{"output":"hello"}', content_type="application/json")
            with patch("requests.post", return_value=response) as post:
                result = self.client.post("/internal/tools", json=body)
            self.assertEqual(result.json(), {"output": "hello"})
            self.assertEqual(
                post.call_args.args[0],
                f"http://executor-{index}/sessions/{index}/tools",
            )
            self.assertEqual(
                post.call_args.kwargs["json"],
                {"tool_data": {k: v for k, v in body.items() if k != "session_id"}},
            )
            response.close.assert_called()

    def test_metadata_comes_from_executor_not_harness(self):
        host = {
            "directory": "/host",
            "worktree": "/host",
            "is_git_repo": False,
            "platform": "host",
            "date": "old",
        }
        remote = {**host, "directory": "/remote", "platform": "executor"}
        response = Mock()
        response.__enter__ = Mock(return_value=response)
        response.__exit__ = Mock(return_value=False)
        response.json.return_value = remote
        with patch("requests.get", return_value=response) as get:
            result = self.client.post(
                "/internal/metadata", json={"session_id": "2", "metadata": host}
            )
        self.assertEqual(result.json(), remote)
        self.assertEqual(get.call_args.args[0], "http://executor-2/sessions/2/metadata")
        response.__exit__.assert_called_once()

    def test_provider_error_body_and_status_are_preserved(self):
        response = upstream(
            b'{"error":"rate limited"}', status=429, content_type="application/json"
        )
        with patch("requests.post", return_value=response):
            result = self.client.post(
                "/internal/llm/v1/chat/completions",
                json={"model": "main"},
                headers={"X-HaaS-Agent": "build", "X-HaaS-Session-ID": "1"},
            )
        self.assertEqual(result.status_code, 429)
        self.assertEqual(result.json(), {"error": "rate limited"})
        response.close.assert_called()
        with patch("requests.post", side_effect=requests.ConnectionError):
            result = self.client.post(
                "/internal/llm/v1/chat/completions",
                json={"model": "main"},
                headers={"X-HaaS-Agent": "build", "X-HaaS-Session-ID": "1"},
            )
        self.assertEqual(result.status_code, 502)

    def test_tool_stream_is_forwarded_without_reframing(self):
        wire = b'data: {"output":"first"}\n\ndata: {"output":"second"}\n\n'
        response = upstream(wire)
        with patch("requests.post", return_value=response):
            result = self.client.post(
                "/internal/tools",
                json={
                    "session_id": "1",
                    "message_id": "m",
                    "call_id": "c",
                    "origin": {"type": "local"},
                    "tool": "bash",
                    "args": {"command": "echo hello"},
                },
            )
        self.assertEqual(result.content, wire)
        self.assertIn("text/event-stream", result.headers["content-type"])
        response.close.assert_called()

    def test_lookup_uses_coordinator_id(self):
        self.assertEqual(
            self.database.get_session(1).executor_worker_id, "http://executor-1/"
        )
        with self.assertRaises(KeyError):
            self.database.get_session(3)
