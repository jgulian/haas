"""Profiles: a run's record as the spans the docs' timing templates average over. Start at
spans."""

from datetime import datetime

from .diagram import Recorded


def spans(entries: list[Recorded]) -> list[dict]:
    """The spans in `entries` and the client's marks, as instants named `client::<mark>`, with
    when each started and ended in seconds from the first entry, in start order.

    A span's end is paired with the latest start of a span of its name that is still open,
    which keeps spans a killed process never ended from taking a later one's start. A span
    whose start is missing, as when its trace begins partway, starts as long before its end as
    it ran and waited; that sum can fall short of its true length."""
    origin = min(entry.time for entry in entries)
    opened: dict[str, list[datetime]] = {}
    found = []
    for entry in sorted(entries, key=lambda entry: entry.time):
        path = entry.mark.path
        if entry.mark.kind == "client":
            start, name = entry.time, f"client::{path}"
        elif " > " in path:
            continue
        elif entry.mark.kind == "span":
            opened.setdefault(path, []).append(entry.time)
            continue
        else:
            starts = opened.get(path)
            start = starts.pop() if starts else entry.time - entry.busy - entry.idle
            name = path
        found.append(
            {
                "span": name,
                "start": (start - origin).total_seconds(),
                "end": (entry.time - origin).total_seconds(),
            }
        )
    return sorted(found, key=lambda span: span["start"])
