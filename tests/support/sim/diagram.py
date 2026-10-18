"""Checks a run against a Mermaid sequence diagram from the docs. Each arrow names what marks
it in a `%%` comment above it: `span: <path>` for a span's start, `span end: <path>` for its end,
or `client: <name>` for something the scenario's client recorded. A path is `module::function`,
optionally under its parent span, `module::parent > module::function`, which matches the parent
by its function only. `|` separates alternatives, as for a span that differs by harness. Start
at Diagram.

The check projects the diagram onto each lifeline, the side that makes an arrow: the SDK for
`client` marks, else the arrow's sender, with the harness manager and the harness one lifeline
and the workspace service and its VM another. What a lifeline recorded, in time order, must
then match its projection exactly, where a `loop` repeats any number of times, an `alt` takes
one branch and an `opt` may be skipped. Lifelines run concurrently, so only their own order is
checked. A lifeline's record is cut to the window from its first arrow to its last: what comes
before or after, such as building or hibernating the workspace's VM, belongs to other
diagrams."""

import json
import re
from collections.abc import Iterator
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

# Tracing's abbreviations for the units of the durations in a span's close event.
UNITS = {"ns": 1e-9, "µs": 1e-6, "ms": 1e-3, "s": 1.0}

# The lifeline each participant's arrows belong to.
LIFELINES = {"SDK": "sdk", "API": "api", "HM": "harness", "H": "harness"}
WORKSPACE = "workspace"
# The process a scenario's client marks are recorded as, beside HaaS's own.
CLIENT = "client"
# The fields a span takes from the spans it runs under, which the docs' timings pair spans by.
INHERITED = ("thread", "workspace")
ARROW = re.compile(r"^(\w+)\s*-{1,2}>>?\s*(\w+)\s*:")
MARK = re.compile(r"^%%\s*(span end|span|client):\s*(.+)$")


@dataclass(frozen=True)
class Mark:
    """One thing a run records: a span starting or ending, or a client step. `path` is the
    span's `module::function`, preceded by its parent's function for a nested span."""

    kind: str
    path: str

    def __str__(self) -> str:
        return f"{self.kind}: {self.path}"


@dataclass(eq=False)
class Arrow:
    lifeline: str
    label: str
    # Each step is the alternatives that may mark it.
    steps: list[frozenset[Mark]]


@dataclass
class Block:
    kind: str
    branches: list[list["Arrow | Block"]] = field(default_factory=lambda: [[]])


@dataclass(frozen=True)
class Recorded:
    """A mark the process `process` recorded at `time`, where the client's marks are CLIENT's.
    A span's end also carries how long the span spent running (`busy`) and awaiting (`idle`),
    which add up to its length. A span's start and end carry its fields, with the INHERITED
    ones of the spans it runs under that it lacks, and its parent's function, as the trace
    records them."""

    time: datetime
    process: str
    mark: Mark
    busy: timedelta = timedelta()
    idle: timedelta = timedelta()
    fields: dict[str, Any] = field(default_factory=dict, hash=False)
    parent: str | None = None

    @classmethod
    def in_trace(cls, path: Path, process: str) -> list["Recorded"]:
        """The span starts and ends in the trace file `HAAS_TRACE_FILE` had `process` write.
        Only complete lines count, since a running process may be partway through writing its
        last. A nested span is recorded twice, the second time under its parent's function,
        as a diagram marks it."""
        recorded = []
        for line in path.read_text().split("\n")[:-1]:
            event = json.loads(line)
            kind = {"new": "span", "close": "end"}.get(event["fields"].get("message"))
            if kind is None or "span" not in event:
                continue
            parents = event.get("spans", [])
            fields = {
                key: parent[key]
                for parent in parents
                for key in INHERITED
                if key in parent
            }
            fields |= event["span"]
            module = event["target"].rsplit("::", 1)[-1]
            name = f"{module}::{fields.pop('name')}"
            entry = cls(
                datetime.fromisoformat(event["timestamp"]),
                process,
                Mark(kind, name),
                _duration(event["fields"].get("time.busy")),
                _duration(event["fields"].get("time.idle")),
                fields,
                parents[-1]["name"] if parents else None,
            )
            recorded.append(entry)
            if entry.parent is not None:
                nested = Mark(kind, f"{entry.parent} > {name}")
                recorded.append(replace(entry, mark=nested))
        return recorded


@dataclass(frozen=True)
class Matched:
    """A recorded mark and the arrow it marks."""

    entry: Recorded
    arrow: Arrow


@dataclass
class Diagram:
    body: list[Arrow | Block]

    @classmethod
    def in_docs(cls, source: Path, title: str) -> "Diagram":
        """The diagram in the doc comments of `source` that follows the line containing
        `title`."""
        lines = [
            line.strip().removeprefix("//!").removeprefix("///").strip()
            for line in source.read_text().splitlines()
        ]
        start = next(i for i, line in enumerate(lines) if title in line)
        opening = lines.index("```mermaid", start)
        closing = lines.index("```", opening + 1)
        return cls.parse(lines[opening + 1 : closing])

    @classmethod
    def parse(cls, lines: list[str]) -> "Diagram":
        stack = [Block("diagram")]
        pending: list[frozenset[Mark]] = []
        for line in lines:
            if marked := MARK.match(line):
                kind, paths = marked.groups()
                kind = "end" if kind == "span end" else kind
                pending.append(
                    frozenset(Mark(kind, _path(path)) for path in paths.split("|"))
                )
            elif arrow := ARROW.match(line):
                assert pending, f"The arrow has no mark: {line}"
                sender = arrow.group(1)
                client = all(mark.kind == "client" for step in pending for mark in step)
                lifeline = "sdk" if client else LIFELINES.get(sender, WORKSPACE)
                label = line.split(":", 1)[1].strip()
                stack[-1].branches[-1].append(Arrow(lifeline, label, pending))
                pending = []
            elif line.split(" ", 1)[0] in ("loop", "alt", "opt"):
                block = Block(line.split(" ", 1)[0])
                stack[-1].branches[-1].append(block)
                stack.append(block)
            elif line.startswith("else"):
                stack[-1].branches.append([])
            elif line == "end":
                stack.pop()
        assert len(stack) == 1, "Unclosed block"
        return cls(stack[0].branches[0])

    def arrows(self) -> list[Arrow]:
        """Every arrow, in the order the diagram draws them."""
        return _arrows(self.body)

    def match(self, recorded: list[Recorded]) -> list[Matched]:
        """The marks of the diagram's arrows in `recorded`, each lifeline's cut to its window,
        with the arrow each marks, in time order. Fails when a lifeline doesn't follow the
        diagram."""
        matched = []
        for lifeline, seen in self._windows(recorded).items():
            arrows = [arrow for arrow in self.arrows() if arrow.lifeline == lifeline]
            found = next(
                (
                    taken
                    for end, taken in _match(self.body, lifeline, seen, 0)
                    if end == len(seen)
                ),
                None,
            )
            assert found is not None, (
                f"The {lifeline} lifeline doesn't follow the diagram. It recorded:\n"
                + "\n".join(f"  {entry.time.time()} {entry.mark}" for entry in seen)
                + "\nwhere the diagram has, in order:\n"
                + "\n".join(f"  {arrow.label}: {_steps(arrow)}" for arrow in arrows)
            )
            matched.extend(Matched(seen[index], arrow) for index, arrow in found)
        return sorted(matched, key=lambda found: found.entry.time)

    def _windows(self, recorded: list[Recorded]) -> dict[str, list[Recorded]]:
        """Each lifeline's marks in time order, from its first arrow to its last."""
        windows = {}
        for lifeline in sorted({arrow.lifeline for arrow in _arrows(self.body)}):
            arrows = [
                arrow for arrow in _arrows(self.body) if arrow.lifeline == lifeline
            ]
            own = {mark for arrow in arrows for step in arrow.steps for mark in step}
            seen = sorted(
                (entry for entry in recorded if entry.mark in own),
                key=lambda entry: entry.time,
            )
            starts = [
                i for i, entry in enumerate(seen) if entry.mark in arrows[0].steps[0]
            ]
            ends = [
                i for i, entry in enumerate(seen) if entry.mark in arrows[-1].steps[-1]
            ]
            assert starts and ends, f"{lifeline} recorded none of its arrows"
            windows[lifeline] = seen[starts[0] : ends[-1] + 1]
        return windows

    def check(self, recorded: list[Recorded]) -> None:
        """Asserts that every lifeline recorded its projection of the diagram, in order."""
        self.match(recorded)


def _path(path: str) -> str:
    """A tag's span path as a trace records it: a parent by its function alone, since a span's
    parents carry no module."""
    if ">" not in path:
        return path.strip()
    parent, child = (part.strip() for part in path.split(">"))
    return f"{parent.rsplit('::', 1)[-1]} > {child}"


def _arrows(body: list[Arrow | Block]) -> list[Arrow]:
    found = []
    for node in body:
        if isinstance(node, Arrow):
            found.append(node)
        else:
            for branch in node.branches:
                found.extend(_arrows(branch))
    return found


def _steps(arrow: Arrow) -> str:
    return " then ".join(
        " | ".join(map(str, sorted(step, key=str))) for step in arrow.steps
    )


def _match(
    body: list[Arrow | Block], lifeline: str, seen: list[Recorded], index: int
) -> Iterator[tuple[int, list[tuple[int, Arrow]]]]:
    """Every way `body`, as `lifeline` records it, matches `seen` from `index`: where each
    match ends, and the arrow each mark it took belongs to."""
    if not body:
        yield index, []
        return
    first, rest = body[0], body[1:]
    for middle, taken in _node(first, lifeline, seen, index):
        for end, more in _match(rest, lifeline, seen, middle):
            yield end, taken + more


def _node(
    node: Arrow | Block, lifeline: str, seen: list[Recorded], index: int
) -> Iterator[tuple[int, list[tuple[int, Arrow]]]]:
    if isinstance(node, Arrow):
        if node.lifeline != lifeline:
            yield index, []
            return
        taken = []
        for step in node.steps:
            if index == len(seen) or seen[index].mark not in step:
                return
            taken.append((index, node))
            index += 1
        yield index, taken
    elif node.kind == "alt":
        for branch in node.branches:
            yield from _match(branch, lifeline, seen, index)
    elif node.kind == "opt":
        yield from _match(node.branches[0], lifeline, seen, index)
        yield index, []
    else:
        yield from _loop(node.branches[0], lifeline, seen, index)


def _loop(
    body: list[Arrow | Block], lifeline: str, seen: list[Recorded], index: int
) -> Iterator[tuple[int, list[tuple[int, Arrow]]]]:
    """A loop's body repeated as many times as it matches, most first. A repetition that takes
    nothing ends it."""
    for middle, taken in _match(body, lifeline, seen, index):
        if middle > index:
            for end, more in _loop(body, lifeline, seen, middle):
                yield end, taken + more
    yield index, []


def _duration(text: str | None) -> timedelta:
    """A duration as tracing writes it, such as `523µs` or `1.2ms`; none for a span's start."""
    if text is None:
        return timedelta()
    number = re.match(r"[\d.]+", text)
    assert number is not None, f"Not a duration: {text}"
    return timedelta(seconds=float(number.group()) * UNITS[text[number.end() :]])
