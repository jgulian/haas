from dataclasses import asdict
import json
import unittest
from unittest.mock import Mock
from fastapi.testclient import TestClient
from src.harness_worker.api import create_app
from src.harness_worker.harnesses.base import (
    Harness,
    HarnessEvent,
    SessionNotFound,
    SessionBusy,
)


class HarnessAPITests(unittest.TestCase):
    def test_routes_delegate_to_injected_harness(self):
        harness = Mock(spec=Harness)
        event = HarnessEvent("done", "session", {})
        closed = []

        def stream():
            try:
                yield event
            finally:
                closed.append(True)

        harness.send_message.return_value = stream()
        with TestClient(create_app(harness)) as client:
            created = client.put("/workspaces/session")
            self.assertEqual(created.status_code, 204)
            self.assertEqual(created.content, b"")
            response = client.post(
                "/sessions/session/messages", json={"message": "hello"}
            )
            self.assertEqual(response.status_code, 200)
            self.assertIn("text/event-stream", response.headers["content-type"])
            self.assertEqual(response.text, f"data: {json.dumps(asdict(event))}\n\n")
            self.assertEqual(client.delete("/workspaces/session").status_code, 204)
        harness.create_session.assert_called_once_with("session")
        harness.send_message.assert_called_once_with("session", "hello")
        harness.delete_session.assert_called_once_with("session")
        harness.start.assert_not_called()
        harness.stop.assert_not_called()
        self.assertEqual(closed, [True])

    def test_missing_and_busy_sessions(self):
        harness = Mock(spec=Harness)
        with TestClient(create_app(harness)) as client:
            for error, status in [(SessionNotFound("s"), 404), (SessionBusy("s"), 409)]:
                harness.send_message.side_effect = error
                response = client.post("/sessions/s/messages", json={"message": "hi"})
                self.assertEqual(response.status_code, status)


if __name__ == "__main__":
    unittest.main()
