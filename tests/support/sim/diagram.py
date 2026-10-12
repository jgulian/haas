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
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

# The lifeline each participant's arrows belong to.
LIFELINES = {"SDK": "sdk", "API": "api", "HM": "harness", "H": "harness"}
WORKSPACE = "workspace"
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


@dataclass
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
    time: datetime
    mark: Mark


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

    def check(self, recorded: list[Recorded]) -> None:
        """Asserts that every lifeline recorded its projection of the diagram, in order."""
        marks = sorted(
            {
                mark
                for arrow in _arrows(self.body)
                for step in arrow.steps
                for mark in step
            },
            key=str,
        )
        symbols = {mark: chr(0x100 + index) for index, mark in enumerate(marks)}
        lifelines = sorted({arrow.lifeline for arrow in _arrows(self.body)})
        for lifeline in lifelines:
            arrows = [
                arrow for arrow in _arrows(self.body) if arrow.lifeline == lifeline
            ]
            own = {mark for arrow in arrows for step in arrow.steps for mark in step}
            seen = sorted(
                (entry for entry in recorded if entry.mark in own),
                key=lambda entry: entry.time,
            )
            first = {mark for mark in arrows[0].steps[0]}
            last = {mark for mark in arrows[-1].steps[-1]}
            starts = [i for i, entry in enumerate(seen) if entry.mark in first]
            ends = [i for i, entry in enumerate(seen) if entry.mark in last]
            assert starts and ends, f"{lifeline} recorded none of its arrows"
            seen = seen[starts[0] : ends[-1] + 1]
            pattern = _pattern(self.body, lifeline, symbols)
            text = "".join(symbols[entry.mark] for entry in seen)
            assert re.fullmatch(pattern, text), (
                f"The {lifeline} lifeline doesn't follow the diagram. It recorded:\n"
                + "\n".join(f"  {entry.time.time()} {entry.mark}" for entry in seen)
                + "\nwhere the diagram has, in order:\n"
                + "\n".join(
                    f"  {arrow.label}: {' then '.join(' | '.join(map(str, sorted(step, key=str))) for step in arrow.steps)}"
                    for arrow in arrows
                )
            )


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


def _pattern(body: list[Arrow | Block], lifeline: str, symbols: dict[Mark, str]) -> str:
    """A regular expression over mark symbols matching `body` as `lifeline` records it."""
    parts = []
    for node in body:
        if isinstance(node, Arrow):
            if node.lifeline == lifeline:
                parts.extend(
                    "[" + "".join(symbols[mark] for mark in step) + "]"
                    for step in node.steps
                )
            continue
        branches = "|".join(
            _pattern(branch, lifeline, symbols) for branch in node.branches
        )
        suffix = {"loop": "*", "alt": "", "opt": "?"}[node.kind]
        parts.append(f"(?:{branches}){suffix}")
    return "".join(parts)


def read_trace(path: Path) -> list[Recorded]:
    """The span starts and ends in a process's trace file, as `HAAS_TRACE_FILE` writes it."""
    recorded = []
    for line in path.read_text().splitlines():
        event = json.loads(line)
        kind = {"new": "span", "close": "end"}.get(event["fields"].get("message"))
        if kind is None or "span" not in event:
            continue
        module = event["target"].rsplit("::", 1)[-1]
        name = f"{module}::{event['span']['name']}"
        parents = event.get("spans", [])
        time = datetime.fromisoformat(event["timestamp"])
        recorded.append(Recorded(time, Mark(kind, name)))
        if parents:
            nested = f"{parents[-1]['name']} > {name}"
            recorded.append(Recorded(time, Mark(kind, nested)))
    return recorded
