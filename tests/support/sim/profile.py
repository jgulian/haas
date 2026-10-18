"""Profiles: what HaaS's processes and a scripted client did, as spans, kept as a Chrome trace
event file that Perfetto opens as it is, and taken as the samples the docs' diagram timings
average over. This module owns that format both ways; nothing else parses it. It imports
`diagram` for the records it builds spans from. Start at Span."""

import json
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from .diagram import CLIENT, INHERITED, Recorded

SECOND = timedelta(seconds=1)
# A trace event's time and length are in microseconds.
MICROSECONDS = 1_000_000


@dataclass(frozen=True)
class Span:
    """One span one process ran, or a client mark as a span named `client::<mark>` that ends
    as it starts, timed in seconds from the profile's first event. `parent` is the span it ran
    under, `fields` what it recorded, such as its workspace."""

    name: str
    process: str
    start: float
    end: float
    busy: float = 0.0
    idle: float = 0.0
    parent: str | None = None
    fields: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_trace(cls, recorded: list[Recorded]) -> tuple[list["Span"], int]:
        """The spans and client marks in `recorded`, in start order, and how many spans
        started without ending, as a killed process's do.

        A span is built from its end alone: it started as long before as it ran and waited,
        so concurrent spans of one name keep their own starts. Its parent is the span of the
        parent's function in the same process that ends soonest after it; a parent that never
        ended keeps the bare function name the trace gives it.

        Assumptions: `recorded` holds at least one entry, as Recorded.in_trace and a
        scenario's client record them.
        """
        own = [entry for entry in recorded if " > " not in entry.mark.path]
        origin = min(entry.time - entry.busy - entry.idle for entry in own)
        ends = [entry for entry in own if entry.mark.kind == "end"]
        functions: dict[tuple[str, str], list[tuple[datetime, str]]] = {}
        for entry in ends:
            function = entry.mark.path.rsplit("::", 1)[-1]
            functions.setdefault((entry.process, function), []).append(
                (entry.time, entry.mark.path)
            )

        def seconds(time: datetime) -> float:
            return (time - origin) / SECOND

        spans = []
        for entry in own:
            if entry.mark.kind == "span":
                continue
            name = entry.mark.path
            if entry.mark.kind == "client":
                name = f"{CLIENT}::{name}"
            parent = entry.parent
            if parent is not None:
                later = [
                    found
                    for found in functions.get((entry.process, parent), [])
                    if found[0] >= entry.time
                ]
                parent = min(later)[1] if later else parent
            spans.append(
                cls(
                    name,
                    entry.process,
                    seconds(entry.time - entry.busy - entry.idle),
                    seconds(entry.time),
                    entry.busy / SECOND,
                    entry.idle / SECOND,
                    parent,
                    entry.fields,
                )
            )
        unclosed = sum(entry.mark.kind == "span" for entry in own) - len(ends)
        return sorted(spans, key=Span._order), unclosed

    @staticmethod
    def write(spans: list["Span"], path: Path, *, unclosed: int, revision: str) -> None:
        """Writes `spans` to `path` as a Chrome trace event file. Each process is a pid, named
        by a metadata event, and each span a complete event on a lane, its tid, where spans
        that overlap without nesting take different lanes. Its args hold its busy and idle
        times, its parent and its fields. The client's marks are instant events in the pid
        CLIENT, with their fields as args. `otherData` names the HaaS `revision`, HaaS's processes in pid order, and how
        many spans never ended."""
        ordered = sorted(spans, key=Span._order)
        processes = list(
            dict.fromkeys(span.process for span in ordered if span.process != CLIENT)
        )
        named = list(processes)
        if any(span.process == CLIENT for span in ordered):
            named.append(CLIENT)
        pids = {name: pid for pid, name in enumerate(named, 1)}
        events: list[dict[str, Any]] = [
            {"ph": "M", "pid": pid, "name": "process_name", "args": {"name": name}}
            for name, pid in pids.items()
        ]
        lanes: dict[str, list[list[Span]]] = {}
        for span in ordered:
            ts = _microseconds(span.start)
            if span.process == CLIENT:
                instant = {"ph": "i", "s": "t", "pid": pids[CLIENT], "tid": 1}
                events.append(
                    instant | {"name": span.name, "ts": ts, "args": span.fields}
                )
                continue
            args: dict[str, Any] = {
                "busy_us": _microseconds(span.busy),
                "idle_us": _microseconds(span.idle),
            }
            if span.parent is not None:
                args["parent"] = span.parent
            events.append(
                {
                    "ph": "X",
                    "pid": pids[span.process],
                    "tid": span._lane(lanes.setdefault(span.process, [])),
                    "name": span.name,
                    "ts": ts,
                    "dur": _microseconds(span.end) - ts,
                    "args": args | span.fields,
                }
            )
        other = {"haas": revision, "processes": processes, "unclosed": unclosed}
        trace = {"displayTimeUnit": "ms", "otherData": other, "traceEvents": events}
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(trace) + "\n")

    @classmethod
    def load(cls, path: Path) -> list["Span"]:
        """The spans and client marks of the profile `write` wrote to `path`, in start order.

        Assumptions: `write` wrote it."""
        events = json.loads(path.read_text())["traceEvents"]
        names = {
            event["pid"]: event["args"]["name"]
            for event in events
            if event["ph"] == "M"
        }
        spans = []
        for event in events:
            if event["ph"] == "M":
                continue
            start = event["ts"] / MICROSECONDS
            if event["ph"] == "i":
                process = names[event["pid"]]
                spans.append(
                    cls(event["name"], process, start, start, fields=event["args"])
                )
                continue
            args = dict(event["args"])
            spans.append(
                cls(
                    event["name"],
                    names[event["pid"]],
                    start,
                    (event["ts"] + event["dur"]) / MICROSECONDS,
                    args.pop("busy_us") / MICROSECONDS,
                    args.pop("idle_us") / MICROSECONDS,
                    args.pop("parent", None),
                    args,
                )
            )
        return sorted(spans, key=Span._order)

    def sample(self) -> dict:
        """The span as one of a sample's entries, with the INHERITED fields it has."""
        own = {key: self.fields[key] for key in INHERITED if key in self.fields}
        return {"span": self.name, "start": self.start, "end": self.end} | own

    def _lane(self, lanes: list[list["Span"]]) -> int:
        """The first of a process's `lanes` the span fits on, counting from 1, added to it.
        Each lane holds the spans still open at this one's start, outermost first, and takes
        this one when it nests in the innermost. Spans come in start order."""
        for number, stack in enumerate(lanes, 1):
            while stack and stack[-1].end <= self.start:
                stack.pop()
            if not stack or stack[-1].end >= self.end:
                stack.append(self)
                return number
        lanes.append([self])
        return len(lanes)

    def _order(self) -> tuple[float, float]:
        """Start order, outermost first among spans that start together."""
        return (self.start, -self.end)


def _microseconds(seconds: float) -> int:
    return round(seconds * MICROSECONDS)
