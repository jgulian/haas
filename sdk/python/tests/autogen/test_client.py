import json
from concurrent.futures import ThreadPoolExecutor
from email.parser import BytesParser
from email.policy import HTTP
from threading import Barrier

import httpx
import pytest
from haas import Haas, StreamError, tool


def frame(cursor, events=()):
    return f"event: events\nid: {cursor}\ndata: {json.dumps({'cursor': cursor, 'events': list(events)})}\n\n"


def form_parts(request):
    """Decode a multipart request into {name: (content type, body)}."""
    header = f"content-type: {request.headers['content-type']}\r\n\r\n".encode()
    message = BytesParser(policy=HTTP).parsebytes(header + request.read())
    return {
        part.get_param("name", header="content-disposition"): (
            part.get_content_type(),
            part.get_payload(decode=True),
        )
        for part in message.iter_parts()
    }


class Body(httpx.SyncByteStream):
    def __init__(self, text):
        self.text = text.encode()
        self.closed = False

    def __iter__(self):
        for index in range(0, len(self.text), 7):
            yield self.text[index : index + 7]

    def close(self):
        self.closed = True


@pytest.fixture
def setup(tmp_path):
    archive = tmp_path / "workspace.tar.gz"
    archive.write_bytes(b"archive")
    requests = []
    bodies = []
    replies = []

    def handle(request):
        requests.append(request)
        if request.url.path == "/sessions":
            parts = form_parts(request)
            assert list(parts) == ["config", "archive"]
            assert parts["archive"] == ("application/gzip", b"archive")
            return httpx.Response(
                201, json={"session_id": "session", "thread_id": "thread"}
            )
        if request.method == "GET":
            body = Body(replies.pop(0))
            bodies.append(body)
            return httpx.Response(
                200, headers={"content-type": "text/event-stream"}, stream=body
            )
        return httpx.Response(204 if request.method == "DELETE" else 202)

    client = Haas(http_client=httpx.Client(transport=httpx.MockTransport(handle)))
    yield client, archive, requests, replies, bodies
    client.close()


@pytest.fixture
def session_with(tmp_path):
    archive = tmp_path / "workspace.tar.gz"
    archive.write_bytes(b"archive")
    clients = []

    def create(respond):
        def handle(request):
            if request.url.path == "/sessions":
                return httpx.Response(
                    201, json={"session_id": "session", "thread_id": "thread"}
                )
            return respond(request)

        client = Haas(http_client=httpx.Client(transport=httpx.MockTransport(handle)))
        clients.append(client)
        return client.sessions.create(archive=archive)

    yield create
    for client in clients:
        client.close()


def test_create_sends_defaults_and_session_options(setup):
    client, archive, requests, _, _ = setup
    client.sessions.create(archive=archive)
    content_type, config = form_parts(requests[-1])["config"]
    assert content_type == "application/json"
    assert json.loads(config) == {
        "harness": "opencode",
        "consistency": "interactive",
        "tools": [],
    }

    @tool(parameters='{"type": "object", "required": ["key"]}')
    def lookup(key: str) -> str:
        """Find a record."""
        return key

    @tool
    def notify() -> None:
        pass

    client.sessions.create(
        archive=archive,
        consistency="full",
        model="provider/model",
        system_prompt="Be brief.",
        tools=[lookup, notify],
    )
    assert json.loads(form_parts(requests[-1])["config"][1]) == {
        "harness": "opencode",
        "consistency": "full",
        "model": "provider/model",
        "system_prompt": "Be brief.",
        "tools": [
            {
                "name": "lookup",
                "description": "Find a record.",
                "parameters": '{"type": "object", "required": ["key"]}',
            },
            {
                "name": "notify",
                "description": "",
                "parameters": '{"type": "object", "properties": {}}',
            },
        ],
    }


def test_send_resume_replay_and_explicit_lifetimes(setup):
    client, archive, requests, replies, bodies = setup
    session = client.sessions.create(archive=archive)
    assert (session.id, session.thread_id, session.cursor) == ("session", "thread", 0)
    session.send("hello")
    assert json.loads(requests[-1].content) == {"message": "hello"}

    replies.append(": heartbeat\n\n" + frame(1) + frame(2))
    stream = session.listen()
    assert next(stream).cursor == 1
    assert session.cursor == 1
    with pytest.raises(RuntimeError, match="existing listener"):
        session.listen()
    stream.close()
    assert bodies[-1].closed
    assert not any(request.method == "DELETE" for request in requests)

    replies.append(
        frame(2, [{"type": "turn_finished", "outcome": {"type": "completed"}}])
    )
    resumed = session.listen()
    assert requests[-1].url.params["after"] == "1"
    assert next(resumed).turn_done
    assert list(resumed) == []
    assert resumed.closed

    replies.append(frame(1))
    assert [batch.cursor for batch in session.listen(after=0)] == [1]
    session.stop()
    session.stop()
    assert sum(request.method == "DELETE" for request in requests) == 1
    with pytest.raises(RuntimeError, match="stopped"):
        session.send("again")

    replies.append(frame(2))
    stream = session.listen()
    client.close()
    assert stream.closed and bodies[-1].closed
    assert sum(request.method == "DELETE" for request in requests) == 1


@pytest.mark.parametrize(
    "text,error",
    [
        ('event: error\ndata: {"error":"ingestion failed"}\n\n', StreamError),
        ('event: events\nid: 2\ndata: {"cursor":1,"events":[]}\n\n', ValueError),
        ("event: events\nid: 1\ndata: invalid\n\n", ValueError),
        (frame(1) + frame(1), ValueError),
    ],
)
def test_stream_errors_close_and_preserve_last_delivered_cursor(setup, text, error):
    client, archive, _, replies, bodies = setup
    session = client.sessions.create(archive=archive)
    replies.append(text)
    stream = session.listen()
    with pytest.raises(error):
        list(stream)
    assert stream.closed and bodies[-1].closed
    assert session.cursor == (1 if text == frame(1) + frame(1) else 0)


def test_multiline_data_unknown_events_and_incomplete_frame(setup):
    client, archive, _, replies, _ = setup
    session = client.sessions.create(archive=archive)
    replies.append(
        "event: future\ndata: ignored\n\n"
        'event: events\nid: 1\ndata: {"cursor":1,\ndata: "events":[]}\n\n'
        'event: events\nid: 2\ndata: {"cursor":2,"events":[]}\n'
    )
    assert [batch.cursor for batch in session.listen()] == [1]
    assert session.cursor == 1


def test_http_failure_does_not_mark_session_stopped(session_with):
    requests = []

    def fail_once(request):
        requests.append(request)
        return httpx.Response(503 if len(requests) == 1 else 204)

    session = session_with(fail_once)
    with pytest.raises(httpx.HTTPStatusError):
        session.stop()
    session.stop()
    assert len(requests) == 2


def test_sessions_run_concurrently(tmp_path):
    barrier = Barrier(2)
    archive = tmp_path / "archive"
    archive.write_bytes(b"archive")

    def handle(request):
        if request.method == "POST":
            index = barrier.wait(timeout=5)
            return httpx.Response(
                201, json={"session_id": str(index), "thread_id": str(index)}
            )
        cursor = int(request.url.path.split("/")[2]) + 1
        barrier.wait(timeout=5)
        return httpx.Response(
            200, headers={"content-type": "text/event-stream"}, text=frame(cursor)
        )

    client = Haas(http_client=httpx.Client(transport=httpx.MockTransport(handle)))

    def run():
        session = client.sessions.create(archive=archive)
        batches = list(session.listen())
        assert session.cursor == int(session.id) + 1
        return session.id, batches[0].cursor

    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(lambda _: run(), range(2)))
        assert set(results) == {("0", 1), ("1", 2)}
    finally:
        client.close()


@pytest.mark.parametrize(
    "status,content_type,error",
    [
        (404, "application/json", httpx.HTTPStatusError),
        (200, "application/json", ValueError),
    ],
)
def test_listener_setup_failure_closes_response(
    session_with, status, content_type, error
):
    body = Body('{"error":"missing"}')
    session = session_with(
        lambda request: httpx.Response(
            status, headers={"content-type": content_type}, stream=body
        )
    )
    with pytest.raises(error) as caught:
        session.listen()
    assert body.closed
    assert session.cursor == 0
    if status == 404:
        assert caught.value.response.json() == {"error": "missing"}


def test_network_failure_keeps_resume_cursor(session_with):
    class BrokenBody(Body):
        def __iter__(self):
            yield self.text
            raise httpx.ReadError("connection lost")

    body = BrokenBody(frame(1))
    session = session_with(
        lambda request: httpx.Response(
            200, headers={"content-type": "text/event-stream"}, stream=body
        )
    )
    stream = session.listen()
    assert next(stream).cursor == 1
    with pytest.raises(httpx.ReadError):
        next(stream)
    assert body.closed and stream.closed
    assert session.cursor == 1


def test_submit_tool_result_posts_one_answer(setup):
    client, archive, requests, _, _ = setup
    session = client.sessions.create(archive=archive)
    session.submit_tool_result("call/1", output="value of k")
    assert requests[-1].url.raw_path == b"/threads/thread/tool_results/call%2F1"
    assert json.loads(requests[-1].content) == {"output": "value of k"}

    session.submit_tool_result("call-2", error="database offline")
    assert json.loads(requests[-1].content) == {"error": "database offline"}

    sent = len(requests)
    for answer in [{}, {"output": "x", "error": "y"}]:
        with pytest.raises(ValueError, match="exactly one"):
            session.submit_tool_result("call-3", **answer)
    assert len(requests) == sent


def test_submit_tool_result_raises_when_call_is_not_pending(session_with):
    session = session_with(lambda request: httpx.Response(404))
    with pytest.raises(httpx.HTTPStatusError):
        session.submit_tool_result("done", output="late")
