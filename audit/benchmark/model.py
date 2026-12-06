"""The model a benchmark's agents call, which answers each call as the plan says."""

import json
import re
import threading
from collections.abc import Callable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Self

from plan import Plan

SESSION_HEADER = "Haas-Session"
"""The header haas names each call's session in."""

_MESSAGE = re.compile(r"This is message (\d+)\.")

_RESPONSE = {
    "object": "response",
    "created_at": 0,
    "completed_at": 0,
    "status": "completed",
    "incomplete_details": None,
    "model": "benchmark",
    "previous_response_id": None,
    "instructions": None,
    "error": None,
    "tools": [],
    "tool_choice": "auto",
    "truncation": "disabled",
    "parallel_tool_calls": True,
    "text": {"format": {"type": "text"}},
    "top_p": 1.0,
    "presence_penalty": 0.0,
    "frequency_penalty": 0.0,
    "top_logprobs": 0,
    "temperature": 1.0,
    "reasoning": None,
    "usage": None,
    "max_output_tokens": None,
    "max_tool_calls": None,
    "store": False,
    "background": False,
    "service_tier": "default",
    "metadata": {},
    "safety_identifier": None,
    "prompt_cache_key": None,
}
"""What every answer has, besides its ID and output."""


def message(number: int) -> str:
    """The message a session sends for the turn numbered `number`, counting the turns of the
    sessions it's forked from."""
    return f"This is message {number}."


class Model:
    """An Open Responses server that answers each session's calls from `plan`, once the session's
    haas session is added. It serves while it's entered."""

    def __init__(self, plan: Plan):
        self._plan = plan
        self._sessions: dict[int, int] = {}
        """Each haas session's session in the plan."""
        self._lock = threading.Lock()
        self.calls = 0
        self.before_answering: Callable[[int, int, int], None] = lambda *call: None
        """Called with each call's session, turn and call before it's answered."""
        self._http = ThreadingHTTPServer(("127.0.0.1", 0), self._handler())
        self._serving = threading.Thread(target=self._http.serve_forever)
        self.url = f"http://127.0.0.1:{self._http.server_port}/v1/responses"

    def __enter__(self) -> Self:
        self._serving.start()

        return self

    def __exit__(self, *exception: object) -> None:
        self._http.shutdown()
        self._serving.join()
        self._http.server_close()

    def add_session(self, haas_session: int, session: int) -> None:
        with self._lock:
            self._sessions[haas_session] = session

    def _answer(self, haas_session: int, request: dict) -> dict:
        with self._lock:
            session = self._sessions[haas_session]
            self.calls += 1
        number, calls = _last_message(request)
        first_turn, first_call = self._plan.start(session)
        turn = number - first_turn
        call = calls - (first_call if turn == 0 else 0)
        self.before_answering(session, turn, call)
        commands = self._plan.sessions[session].turns[turn].commands
        name = f"{session}_{turn}_{call}"
        if call < len(commands):
            output = {
                "type": "function_call",
                "id": f"fc_{name}",
                "call_id": f"call_{name}",
                "name": "exec_command",
                "arguments": json.dumps(
                    {"cmd": commands[call], "yield_time_ms": 30_000}
                ),
                "status": "completed",
            }
        else:
            output = {
                "type": "message",
                "id": f"msg_{name}",
                "role": "assistant",
                "status": "completed",
                "content": [
                    {"type": "output_text", "text": "Done.", "annotations": []}
                ],
            }

        return {**_RESPONSE, "id": f"resp_{name}", "output": [output]}

    def _handler(self) -> type[BaseHTTPRequestHandler]:
        model = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                request = json.loads(
                    self.rfile.read(int(self.headers["Content-Length"]))
                )
                answer = model._answer(int(self.headers[SESSION_HEADER]), request)
                body = json.dumps(answer).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, format: str, *arguments: object) -> None:
                pass

        return Handler


def _last_message(request: dict) -> tuple[int, int]:
    """The number of the last of `message`'s messages in `request`, and how many tool calls the
    model has made since."""
    number = None
    calls = 0
    for item in request["input"]:
        if item["type"] == "function_call":
            calls += 1
        elif item["type"] == "message" and item["role"] == "user":
            for content in item["content"]:
                sent = _MESSAGE.fullmatch(content.get("text", ""))
                if sent is not None:
                    number = int(sent[1])
                    calls = 0
    if number is None:
        raise ValueError("A model call comes after one of the benchmark's messages")

    return number, calls
