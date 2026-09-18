import json
from collections.abc import Iterator
from typing import TYPE_CHECKING

import httpx

from .models import EventBatch

if TYPE_CHECKING:
    from .client import Session


class StreamError(Exception):
    """An error reported by the server's event stream."""


class EventStream(Iterator[EventBatch]):
    def __init__(self, response: httpx.Response, session: "Session", after: int):
        self._response = response
        self._session = session
        self._lines = response.iter_lines()
        self._cursor = after
        self.closed = False

    def __next__(self) -> EventBatch:
        if self.closed:
            raise StopIteration

        try:
            return self._next_batch()
        except BaseException:
            self.close()
            raise

    def _next_batch(self) -> EventBatch:
        event_type = "message"
        event_id = ""
        data: list[str] = []

        for line in self._lines:
            if line == "":
                if data:
                    if event_type == "error":
                        raise StreamError(json.loads("\n".join(data))["error"])
                    if event_type == "events":
                        batch = EventBatch.parse(json.loads("\n".join(data)))
                        if event_id != str(batch.cursor):
                            raise ValueError("SSE id does not match the batch cursor")
                        if batch.cursor <= self._cursor:
                            raise ValueError("Event cursors must increase")

                        self._cursor = batch.cursor
                        self._session._cursor = batch.cursor
                        return batch

                event_type, event_id, data = "message", "", []
                continue

            if line.startswith(":"):
                continue
            field, separator, value = line.partition(":")
            if separator:
                value = value.removeprefix(" ")
            if field == "event":
                event_type = value
            elif field == "id":
                event_id = value
            elif field == "data":
                data.append(value)

        # An unterminated final frame is not delivered or acknowledged.
        raise StopIteration

    def close(self) -> None:
        """Disconnect without stopping the remote session or changing its cursor."""
        if self.closed:
            return
        self.closed = True
        try:
            self._response.close()
        finally:
            self._session._stream = None
            self._session._client._streams.discard(self)
