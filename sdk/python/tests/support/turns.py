"""Assertions shared by SDK integration tests."""

from haas import Session
from support.llm import Step, Text, ToolCall, ToolResult, UserMessage


def workspace_round_trip(token: str) -> dict[str, list[Step]]:
    # Each session deliberately uses the same path; isolation belongs to Haas.
    return {
        "build": [
            Step(
                expect=(UserMessage(contains=f"Store {token}"),),
                parts=(
                    ToolCall(
                        name="bash",
                        arguments={
                            "command": f"printf '%s' '{token}' > session-state.txt; printf '%s' 'stored-{token}'",
                            "description": "Store session state",
                            "workdir": "/workspace",
                        },
                        call_id="store_state",
                    ),
                ),
            ),
            Step(
                expect=(ToolResult(call_id="store_state", contains=f"stored-{token}"),),
                parts=(Text(text=f"Stored {token}."),),
            ),
            Step(
                expect=(UserMessage(contains="Read the stored value"),),
                parts=(
                    ToolCall(
                        name="bash",
                        arguments={
                            "command": "cat session-state.txt",
                            "description": "Read session state",
                            "workdir": "/workspace",
                        },
                        call_id="read_state",
                    ),
                ),
            ),
            Step(
                expect=(ToolResult(call_id="read_state", contains=token),),
                parts=(Text(text=f"Read {token}."),),
            ),
        ],
        "title": [Step(parts=(Text(text="Session state"),), optional=True)],
    }


def send_turn(session: Session, message: str, expected_text: str):
    after = session.cursor
    session.send(message)
    stream = session.listen()
    batches = []
    parts = {}
    try:
        for batch in stream:
            assert batch.cursor > after
            after = batch.cursor
            batches.append(batch)
            for event in batch.events:
                if event["type"] == "content_updated" and event["kind"] == "text":
                    key = (event["message_id"], event["part_id"])
                    update = event["update"]
                    if update["type"] == "snapshot":
                        parts[key] = update["text"]
                    else:
                        parts[key] = parts.get(key, "") + update["text"]
            if batch.turn_done:
                finished = [
                    event for event in batch.events if event["type"] == "turn_finished"
                ]
                assert len(finished) == 1
                assert finished[0]["outcome"]["type"] == "completed", finished
                assert expected_text in "".join(parts.values()), parts
                return batches
        raise AssertionError("Stream ended before the turn finished")
    finally:
        stream.close()


def replay(session: Session, *, after: int = 0):
    # Call after stopping: the stored history is then finite.
    stream = session.listen(after=after)
    try:
        return list(stream)
    finally:
        stream.close()
