"""The model a benchmark's agents call, which answers each call as the plan says."""

import json
import re
import threading
from collections.abc import Callable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Self

from plan import ForkPoint, Plan

_MESSAGE = re.compile(r"This is message (\d+) of session (\d+)\.")

_CALL_ID = re.compile(r"call_(\d+)_\d+_\d+")
"""The ID of a tool call the model made, which starts with the session it answered."""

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


def message(number: int, session: int) -> str:
    """The message `session` sends for the turn numbered `number`, counting the turns of the
    sessions it's forked from."""
    return f"This is message {number} of session {session}."


def message_number(text: str) -> int | None:
    """The number of the turn `text` is the message of, when it's one of `message`'s."""
    sent = _MESSAGE.fullmatch(text)

    return None if sent is None else int(sent[1])


class Model:
    """A Responses API server that answers each session's calls from `plan`, streaming its answers,
    as Codex asks for them. It serves while it's entered.

    A fork's agent is a copy of its parent's, calling the model the same way, so a call's session is
    told by what the call holds (`_last_message`). A fork is restored with the parent's call it's
    forked at waiting for its answer, and haas makes that call again, the same as the parent made
    it. So a call that was answered already is a fork's first call (`Model._claim`)."""

    def __init__(self, plan: Plan):
        self._plan = plan
        self._lock = threading.Lock()
        self._answered: set[tuple[int, int, int]] = set()
        """Each session, turn and call that was answered, or is being answered."""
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

    def _answer(self, request: dict) -> dict:
        session, number, calls = _last_message(request)
        first_turn, first_call = self._plan.start(session)
        turn = number - first_turn
        call = calls - (first_call if turn == 0 else 0)
        with self._lock:
            self.calls += 1
            session, turn, call = self._claim((session, turn, call))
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

    def _claim(self, made: tuple[int, int, int]) -> tuple[int, int, int]:
        """Marks answered the session, turn and call a call is, which is `made` unless that was
        answered already. Then it's the first call of a fork made at `made`, or of a fork of that
        fork made at its first call, and so on: the first whose first call isn't answered, nearest
        forks first, which is the order they're made in."""
        candidates = [made]
        while candidates:
            candidate = candidates.pop(0)
            if candidate not in self._answered:
                self._answered.add(candidate)
                return candidate
            point = ForkPoint(*candidate)
            candidates.extend(
                (fork, 0, 0)
                for fork, planned in enumerate(self._plan.sessions)
                if planned.fork == point
            )

        raise ValueError(f"Call {made} is made again by no fork")

    def _handler(self) -> type[BaseHTTPRequestHandler]:
        model = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                request = json.loads(
                    self.rfile.read(int(self.headers["Content-Length"]))
                )
                answer = model._answer(request)
                body = _event_stream(answer).encode()
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, format: str, *arguments: object) -> None:
                pass

        return Handler


def _event_stream(response: dict) -> str:
    """`response` as the server-sent events of a streamed one: each item of its output as a whole,
    then the response."""
    events = [
        {"type": "response.output_item.done", "output_index": index, "item": item}
        for index, item in enumerate(response["output"])
    ]
    events.append({"type": "response.completed", "response": response})

    return "".join(
        f"event: {event['type']}\ndata: {json.dumps(event)}\n\n" for event in events
    )


def _last_message(request: dict) -> tuple[int, int, int]:
    """The session `request` is made in, the number of the last of `message`'s messages in it, and
    how many tool calls the model has made since. The session is the one the message names, or the
    one the last of those tool calls answered."""
    last = None
    for item in request["input"]:
        if item["type"] == "function_call" and last is not None:
            _, number, calls = last
            answered = _CALL_ID.fullmatch(item["call_id"])
            assert answered is not None, "The model's tool calls have its call IDs"
            last = (int(answered[1]), number, calls + 1)
        elif item["type"] == "message" and item["role"] == "user":
            for content in item["content"]:
                sent = _MESSAGE.fullmatch(content.get("text", ""))
                if sent is not None:
                    last = (int(sent[2]), int(sent[1]), 0)
    if last is None:
        raise ValueError("A model call comes after one of the benchmark's messages")

    return last
