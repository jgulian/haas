"""Session lifecycle and streaming adapter behavior without an LLM."""

import json
import unittest
from unittest.mock import Mock, patch
from src.harness_worker.harnesses.base import SessionBusy, SessionNotFound
from src.harness_worker.harnesses.opencode import OpenCodeHarness, OpenCodeRuntime


def event_response(*events):
    response = Mock()
    response.__enter__ = Mock(return_value=response)
    response.__exit__ = Mock(return_value=False)
    lines = []
    for event in events:
        lines.extend([("data: " + json.dumps(event)).encode("utf-8"), b""])
    response.iter_lines.return_value = iter(lines)
    return response


class OpenCodeHarnessTests(unittest.TestCase):
    def setUp(self):
        self.runtime = Mock(spec=OpenCodeRuntime)
        self.runtime.url = "http://opencode"
        self.harness = OpenCodeHarness(self.runtime)
        with patch(
            "src.harness_worker.harnesses.opencode.adapter.requests.post"
        ) as post:
            post.return_value.json.return_value = {"id": "remote"}
            self.assertIsNone(self.harness.create_session("local"))
            self.assertIsNone(self.harness.create_session("local"))
            self.assertEqual(post.call_count, 1)
            self.assertEqual(
                post.call_args.kwargs["json"],
                {"metadata": {"haas_session_id": "local"}},
            )

    def test_stream_filters_sessions_and_subscribes_before_prompt(self):
        response = event_response(
            {"type": "server.connected"},
            {
                "type": "message.part.delta",
                "properties": {"sessionID": "other", "delta": "wrong"},
            },
            {
                "type": "message.part.delta",
                "properties": {"sessionID": "remote", "delta": "hello"},
            },
            {
                "type": "session.status",
                "properties": {"sessionID": "remote", "status": {"type": "idle"}},
            },
        )
        with (
            patch(
                "src.harness_worker.harnesses.opencode.adapter.requests.get",
                return_value=response,
            ),
            patch(
                "src.harness_worker.harnesses.opencode.adapter.requests.post"
            ) as post,
        ):

            def send(*args, **kwargs):
                response.iter_lines.assert_called_once()
                return Mock()

            post.side_effect = send
            events = list(self.harness.send_message("local", "hello"))
            self.assertEqual([e.type for e in events], ["message.part.delta", "done"])
            self.assertTrue(all(e.session_id == "local" for e in events))
            self.assertEqual(post.call_count, 1)
            self.assertIn("/session/remote/prompt_async", post.call_args.args[0])

    def test_cancel_aborts_only_this_session_and_releases_it(self):
        response = event_response(
            {"type": "server.connected"},
            {
                "type": "message.part.delta",
                "properties": {"sessionID": "remote", "delta": "hello"},
            },
        )
        with (
            patch(
                "src.harness_worker.harnesses.opencode.adapter.requests.get",
                return_value=response,
            ),
            patch(
                "src.harness_worker.harnesses.opencode.adapter.requests.post"
            ) as post,
        ):
            stream = self.harness.send_message("local", "hello")
            next(stream)
            with self.assertRaises(SessionBusy):
                self.harness.send_message("local", "another")
            stream.close()
            self.assertTrue(post.call_args.args[0].endswith("/session/remote/abort"))
            response.__exit__.assert_called_once()
        self.harness.send_message("local", "never consumed").close()
        self.harness.send_message("local", "not stuck").close()

    def test_premature_eof_is_error(self):
        response = event_response({"type": "server.connected"})
        with (
            patch(
                "src.harness_worker.harnesses.opencode.adapter.requests.get",
                return_value=response,
            ),
            patch("src.harness_worker.harnesses.opencode.adapter.requests.post"),
        ):
            events = list(self.harness.send_message("local", "hello"))
        self.assertEqual(events[-1].type, "error")
        self.assertIn("ended before", events[-1].data["message"])

    def test_delete_aborts_then_deletes_without_stopping_runtime(self):
        order = []
        with (
            patch(
                "src.harness_worker.harnesses.opencode.adapter.requests.post",
                side_effect=lambda *a, **k: order.append(a[0]) or Mock(),
            ),
            patch(
                "src.harness_worker.harnesses.opencode.adapter.requests.delete",
                side_effect=lambda *a, **k: order.append(a[0]) or Mock(),
            ),
        ):
            self.harness.delete_session("local")
        self.assertEqual(
            order,
            ["http://opencode/session/remote/abort", "http://opencode/session/remote"],
        )
        self.runtime.stop.assert_not_called()
        with self.assertRaises(SessionNotFound):
            self.harness.send_message("local", "hello")

    def test_runtime_lifetime_is_separate(self):
        self.harness.start()
        self.runtime.start.assert_called_once()
        self.harness.stop()
        self.runtime.stop.assert_called_once()
        with self.assertRaises(SessionNotFound):
            self.harness.delete_session("local")


if __name__ == "__main__":
    unittest.main()
