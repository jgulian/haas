import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from sim.diagram import CLIENT, Mark, Recorded
from sim.profile import Span

# When every recorded line below happened, give or take its offset in seconds.
ORIGIN = datetime(2026, 10, 17, tzinfo=UTC)


def line(
    at: float,
    kind: str,
    span: str,
    *,
    busy: str | None = None,
    idle: str | None = None,
    fields: dict[str, Any] | None = None,
    parents: tuple[dict[str, Any], ...] = (),
) -> dict[str, Any]:
    """A trace line as HAAS_TRACE_FILE has tracing write it, `at` seconds after ORIGIN, for
    the span `span`, `<target>::<function>`."""
    target, name = span.rsplit("::", 1)
    timings = {} if busy is None else {"time.busy": busy, "time.idle": idle}
    return {
        "timestamp": (ORIGIN + timedelta(seconds=at)).isoformat(),
        "level": "INFO",
        "fields": {"message": kind, **timings},
        "target": target,
        "span": {**(fields or {}), "name": name},
        "spans": list(parents),
    }


# Each row: what each process traced, the client's marks as (seconds after ORIGIN, mark), and
# the spans from_trace builds, timed from the first event, with how many never ended.
TRACES = {
    "concurrent spans of one name keep their own starts": (
        {
            "haas": [
                line(0.0001, "new", "haas::holder::save", fields={"workspace": 1}),
                line(0.0002, "new", "haas::holder::save", fields={"workspace": 2}),
                line(
                    0.0007,
                    "close",
                    "haas::holder::save",
                    busy="400µs",
                    idle="200µs",
                    fields={"workspace": 1},
                ),
                line(
                    0.0009,
                    "close",
                    "haas::holder::save",
                    busy="500µs",
                    idle="200µs",
                    fields={"workspace": 2},
                ),
            ]
        },
        [],
        [
            Span(
                "holder::save",
                "haas",
                0.0,
                0.0006,
                0.0004,
                0.0002,
                None,
                {"workspace": 1},
            ),
            Span(
                "holder::save",
                "haas",
                0.0001,
                0.0008,
                0.0005,
                0.0002,
                None,
                {"workspace": 2},
            ),
        ],
        0,
    ),
    "a nested span names its parent with the parent's module": (
        {
            "haas": [
                line(1.0, "new", "haas::harness::manager::drive", fields={"thread": 1}),
                line(
                    1.001,
                    "new",
                    "haas::harness::codex::advance",
                    parents=({"thread": 1, "name": "drive"},),
                ),
                line(
                    1.0035,
                    "close",
                    "haas::harness::codex::advance",
                    busy="1.50ms",
                    idle="1.00ms",
                    parents=({"thread": 1, "name": "drive"},),
                ),
                line(
                    1.25,
                    "close",
                    "haas::harness::manager::drive",
                    busy="20.0ms",
                    idle="230ms",
                    fields={"thread": 1},
                ),
            ]
        },
        [],
        [
            Span("manager::drive", "haas", 0.0, 0.25, 0.02, 0.23, None, {"thread": 1}),
            # It takes the thread of the span it runs under.
            Span(
                "codex::advance",
                "haas",
                0.001,
                0.0035,
                0.0015,
                0.001,
                "manager::drive",
                {"thread": 1},
            ),
        ],
        0,
    ),
    "a span that never ended is counted and parents by its function": (
        {
            "haas": [
                line(2.0, "new", "haas::workspace::holder::lifecycle"),
                line(
                    2.5,
                    "new",
                    "haas::workspace::holder::build",
                    parents=({"name": "lifecycle"},),
                ),
                line(
                    3.0,
                    "close",
                    "haas::workspace::holder::build",
                    busy="100ms",
                    idle="400ms",
                    parents=({"name": "lifecycle"},),
                ),
            ]
        },
        [],
        [Span("holder::build", "haas", 0.5, 1.0, 0.1, 0.4, "lifecycle")],
        1,
    ),
    "each process and the client's marks keep their own process": (
        {
            "api": [
                line(0.5, "new", "haas::api::threads::append", fields={"thread": 1}),
                line(
                    0.502,
                    "close",
                    "haas::api::threads::append",
                    busy="1.50ms",
                    idle="500µs",
                    fields={"thread": 1},
                ),
            ],
            "harness": [
                line(0.55, "new", "haas::harness::manager::drive"),
                line(
                    0.65,
                    "close",
                    "haas::harness::manager::drive",
                    busy="40.0ms",
                    idle="60.0ms",
                ),
            ],
        },
        [(0.499, "send"), (0.7, "turn_finished")],
        [
            Span("client::send", CLIENT, 0.0, 0.0),
            Span(
                "threads::append",
                "api",
                0.001,
                0.003,
                0.0015,
                0.0005,
                None,
                {"thread": 1},
            ),
            Span("manager::drive", "harness", 0.051, 0.151, 0.04, 0.06),
            Span("client::turn_finished", CLIENT, 0.201, 0.201),
        ],
        0,
    ),
}


def recorded(
    tmp_path: Path,
    traces: dict[str, list[dict[str, Any]]],
    marks: list[tuple[float, str]],
) -> list[Recorded]:
    """What a scenario would return for `traces` and `marks`, read back from trace files."""
    found = [
        Recorded(ORIGIN + timedelta(seconds=at), CLIENT, Mark("client", mark))
        for at, mark in marks
    ]
    for process, lines in traces.items():
        path = tmp_path / f"{process}.trace.jsonl"
        path.write_text("".join(json.dumps(event) + "\n" for event in lines))
        found += Recorded.in_trace(path, process)
    return found


@pytest.mark.parametrize(
    ("traces", "marks", "spans", "unclosed"), TRACES.values(), ids=TRACES.keys()
)
def test_spans_are_built_from_their_ends(
    tmp_path: Path,
    traces: dict[str, list[dict[str, Any]]],
    marks: list[tuple[float, str]],
    spans: list[Span],
    unclosed: int,
):
    assert Span.from_trace(recorded(tmp_path, traces, marks)) == (spans, unclosed)


@pytest.mark.parametrize(
    ("traces", "marks", "spans", "unclosed"), TRACES.values(), ids=TRACES.keys()
)
def test_a_written_profile_loads_as_the_spans_it_was_written_from(
    tmp_path: Path,
    traces: dict[str, list[dict[str, Any]]],
    marks: list[tuple[float, str]],
    spans: list[Span],
    unclosed: int,
):
    built, ended = Span.from_trace(recorded(tmp_path, traces, marks))
    Span.write(built, tmp_path / "profile.json", unclosed=ended, revision="abc")
    assert Span.load(tmp_path / "profile.json") == spans


def test_a_profile_is_trace_events_with_spans_that_overlap_without_nesting_on_lanes(
    tmp_path: Path,
):
    spans = [
        Span("holder::lifecycle", "haas", 0.0, 10.0, 1.0, 9.0),
        Span("holder::build", "haas", 1.0, 2.0, 0.5, 0.5, "holder::lifecycle"),
        Span("holder::save", "haas", 1.5, 3.0, 1.0, 0.5, None, {"workspace": 2}),
        Span("client::send", CLIENT, 0.25, 0.25),
        Span("threads::append", "api", 0.5, 0.5),
    ]
    Span.write(spans, tmp_path / "profile.json", unclosed=2, revision="abc")
    assert json.loads((tmp_path / "profile.json").read_text()) == {
        "displayTimeUnit": "ms",
        "otherData": {"haas": "abc", "processes": ["haas", "api"], "unclosed": 2},
        "traceEvents": [
            {"ph": "M", "pid": 1, "name": "process_name", "args": {"name": "haas"}},
            {"ph": "M", "pid": 2, "name": "process_name", "args": {"name": "api"}},
            {"ph": "M", "pid": 3, "name": "process_name", "args": {"name": CLIENT}},
            {
                "ph": "X",
                "pid": 1,
                "tid": 1,
                "name": "holder::lifecycle",
                "ts": 0,
                "dur": 10_000_000,
                "args": {"busy_us": 1_000_000, "idle_us": 9_000_000},
            },
            {
                "ph": "i",
                "s": "t",
                "pid": 3,
                "tid": 1,
                "name": "client::send",
                "ts": 250_000,
                "args": {},
            },
            {
                "ph": "X",
                "pid": 2,
                "tid": 1,
                "name": "threads::append",
                "ts": 500_000,
                "dur": 0,
                "args": {"busy_us": 0, "idle_us": 0},
            },
            {
                "ph": "X",
                "pid": 1,
                "tid": 1,
                "name": "holder::build",
                "ts": 1_000_000,
                "dur": 1_000_000,
                "args": {
                    "busy_us": 500_000,
                    "idle_us": 500_000,
                    "parent": "holder::lifecycle",
                },
            },
            {
                "ph": "X",
                "pid": 1,
                "tid": 2,
                "name": "holder::save",
                "ts": 1_500_000,
                "dur": 1_500_000,
                "args": {"busy_us": 1_000_000, "idle_us": 500_000, "workspace": 2},
            },
        ],
    }
