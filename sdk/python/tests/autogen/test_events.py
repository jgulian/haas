import json
from pathlib import Path

from haas import LogRow
from haas.events import Completed, Content, TurnFinished

FIXTURES = Path(__file__).parents[4] / "tests/fixtures/event_data.json"


def log_row(data):
    return LogRow(event_id=1, type="log", target=None, responds_to=None, data=data)


def test_every_shared_log_fixture_decodes_and_encodes_back_unchanged():
    logs = json.loads(FIXTURES.read_text())["logs"]

    for data in logs:
        event = log_row(data).event
        if data["event"] is None:
            assert event is None
        else:
            assert event is not None
            assert event.model_dump(mode="json") == data["event"]


def test_events_decode_as_their_variant_types():
    finished = log_row(
        {"event": {"type": "turn_finished", "outcome": {"type": "completed"}}}
    ).event
    content = log_row(
        {
            "event": {
                "type": "content",
                "message_id": "m",
                "part_id": "p",
                "kind": "reasoning",
                "text": "Thinking",
            }
        }
    ).event

    assert isinstance(finished, TurnFinished)
    assert isinstance(finished.outcome, Completed)
    assert isinstance(content, Content)
    assert content.kind == "reasoning"


def test_only_log_rows_carry_events():
    response = LogRow(
        event_id=2,
        type="response",
        target=None,
        responds_to=None,
        data={"type": "user_message", "text": "hi"},
    )

    assert response.event is None


def test_an_empty_log_row_carries_no_event():
    assert log_row(None).event is None
