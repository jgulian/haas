from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class EventBatch:
    cursor: int
    events: list[dict[str, Any]]

    @property
    def turn_done(self) -> bool:
        """True for any finished turn, including failed or aborted turns."""
        return any(event["type"] == "turn_finished" for event in self.events)

    @classmethod
    def parse(cls, data: Any) -> "EventBatch":
        if not isinstance(data, dict):
            raise TypeError("Expected an event batch object")

        cursor = data.get("cursor")
        events = data.get("events")
        if type(cursor) is not int or cursor < 1:
            raise ValueError("Expected a positive event cursor")
        if not isinstance(events, list) or any(
            not isinstance(event, dict) or not isinstance(event.get("type"), str)
            for event in events
        ):
            raise ValueError("Expected a list of event objects with a type")

        return cls(cursor=cursor, events=events)
