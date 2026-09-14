"""Coordinator message routing and ordered session teardown."""

import unittest
from unittest.mock import Mock, patch
import requests
from fastapi.testclient import TestClient
from src.coordinator.api import create_app
from src.coordinator.database import MemoryDatabase, Session
from src.coordinator.discovery import WorkerDiscovery
from src.coordinator.routers.llm import LLMConfig


def response(status=204):
    result = requests.Response()
    result.status_code = status
    result._content = b""
    result._content_consumed = True
    return result


class SessionLifecycleTests(unittest.TestCase):
    def setUp(self):
        self.database = MemoryDatabase()
        self.database.add_session(Session("h-1", "e-1", "main-model", "small-model"))
        self.database.add_session(Session("h-2", "e-2", "main-model", "small-model"))
        self.discovery = Mock(spec=WorkerDiscovery)
        self.discovery.get_worker_url.side_effect = {
            "h-1": "http://harness-one/",
            "e-1": "http://executor-one/",
            "h-2": "http://harness-two/",
            "e-2": "http://executor-two/",
        }.__getitem__
        self.client = TestClient(
            create_app(
                self.database, self.discovery, LLMConfig("http://provider/v1", None)
            )
        )
        self.client.__enter__()
        self.addCleanup(self.client.__exit__, None, None, None)

    def test_messages_acknowledge_and_events_relay(self):
        with patch("requests.post", return_value=response(202)) as post:
            result = self.client.post("/sessions/1/messages", json={"message": "hello"})
            self.assertEqual(result.status_code, 202)
            post.assert_called_once_with(
                "http://harness-one/sessions/1/messages",
                json={"message": "hello"},
                timeout=(5, 120),
            )
        upstream = Mock(status_code=200, headers={"Content-Type": "text/event-stream"})
        wire = b'data: {"id":2}\n\n'
        upstream.iter_content.return_value = iter([wire])
        with patch("requests.get", return_value=upstream) as get:
            result = self.client.get("/sessions/1/events?after=1")
            self.assertEqual(result.content, wire)
            get.assert_called_once_with(
                "http://harness-one/sessions/1/events",
                params={"after": 1},
                stream=True,
                timeout=(5, None),
            )

    def test_message_errors_and_missing_sessions(self):
        upstream = response(409)
        upstream.headers["Content-Type"] = "application/json"
        upstream._content = b'{"detail":"busy"}'
        with patch("requests.post", return_value=upstream):
            result = self.client.post("/sessions/1/messages", json={"message": "hello"})
        self.assertEqual(result.status_code, 409)
        self.assertEqual(result.json(), {"detail": "busy"})
        with patch("requests.post", side_effect=requests.ConnectionError):
            self.assertEqual(
                self.client.post(
                    "/sessions/1/messages", json={"message": "hello"}
                ).status_code,
                502,
            )
        with patch("requests.post") as post, patch("requests.delete") as delete:
            for session_id in ("missing", "3"):
                self.assertEqual(
                    self.client.post(
                        f"/sessions/{session_id}/messages", json={"message": "hello"}
                    ).status_code,
                    404,
                )
                self.assertEqual(
                    self.client.delete(f"/sessions/{session_id}").status_code, 404
                )
            post.assert_not_called()
            delete.assert_not_called()

    def test_teardown_deletes_harness_then_executor_then_record(self):
        def delete(url, **kwargs):
            self.database.get_session(1)  # Mapping must remain until cleanup succeeds.
            return response()

        with patch("requests.delete", side_effect=delete) as send:
            result = self.client.delete("/sessions/1")
        self.assertEqual(result.status_code, 204)
        self.assertEqual(result.content, b"")
        self.assertEqual(
            [call.args[0] for call in send.call_args_list],
            ["http://harness-one/workspaces/1", "http://executor-one/workspaces/1"],
        )
        with self.assertRaises(KeyError):
            self.database.get_session(1)
        self.database.get_session(2)
        self.assertEqual(self.client.delete("/sessions/1").status_code, 404)

    def test_failed_cleanup_keeps_record_and_can_be_retried(self):
        with patch("requests.delete", side_effect=[response(), response(503)]) as send:
            result = self.client.delete("/sessions/1")
        self.assertEqual(result.status_code, 502)
        self.assertEqual(send.call_count, 2)
        self.database.get_session(1)
        with patch("requests.delete", side_effect=[response(404), response()]):
            self.assertEqual(self.client.delete("/sessions/1").status_code, 204)
        with self.assertRaises(KeyError):
            self.database.get_session(1)

    def test_harness_failure_does_not_delete_executor_workspace(self):
        with patch("requests.delete", side_effect=requests.ConnectionError) as send:
            self.assertEqual(self.client.delete("/sessions/1").status_code, 502)
        self.assertEqual(send.call_count, 1)
        self.database.get_session(1)
