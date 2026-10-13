#!/usr/bin/env python3
"""Profile repeated turns: run the client-tool turn several turns in a row on real HaaS, keep
every turn after a workspace's first (which waits for its VM to be built), and write every span
each kept turn recorded, with when it started and ended, to `target/profiles/turn.json`, the
profile the turn diagram names. The docs fill its `{{span}}` templates with means over these
turns.

Run it with the workspace's environment and a prepared guest image, such as
`HAAS_QEMU_IMAGE=.haas/alpine-workspace uv run python scripts/profile_turn.py`. Runs alternate
between the harnesses.
"""

import argparse
import asyncio
import json
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tests/support"))

from sim.diagram import Mark, Recorded
from sim.turns import client_tool_turn

OUTPUT = ROOT / "target/profiles/turn.json"
HARNESSES = ("codex", "opencode")


def turns(recorded: list[Recorded]) -> list[list[Recorded]]:
    """A run's record cut into turns, each from its message's `send` to the next."""
    sends = sorted(
        entry.time for entry in recorded if entry.mark == Mark("client", "send")
    )
    return [
        [
            entry
            for entry in recorded
            if start <= entry.time and (end is None or entry.time < end)
        ]
        for start, end in zip(sends, [*sends[1:], None], strict=True)
    ]


def spans(turn: list[Recorded]) -> list[dict]:
    """A turn's spans, from their ends, and the client's marks, as instants named
    `client::<mark>`, in seconds from the turn's start."""
    origin = min(entry.time for entry in turn)
    found = []
    for entry in turn:
        if entry.mark.kind == "end" and " > " not in entry.mark.path:
            start = entry.time - entry.busy - entry.idle
            name = entry.mark.path
        elif entry.mark.kind == "client":
            start = entry.time
            name = f"client::{entry.mark.path}"
        else:
            continue
        found.append(
            {
                "span": name,
                "start": (start - origin).total_seconds(),
                "end": (entry.time - origin).total_seconds(),
            }
        )
    return sorted(found, key=lambda span: span["start"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--turns", type=int, default=40, help="Repeated turns to profile"
    )
    parser.add_argument(
        "--per-run", type=int, default=4, help="Repeated turns in each run"
    )
    args = parser.parse_args()

    profiled: list[list[dict]] = []
    run = 0
    while len(profiled) < args.turns:
        harness = HARNESSES[run % len(HARNESSES)]
        with tempfile.TemporaryDirectory() as directory:
            scenario = client_tool_turn(harness, turns=args.per_run + 1)
            recorded = asyncio.run(scenario.run(Path(directory)))
        profiled += [spans(turn) for turn in turns(recorded)[1:]]
        run += 1
        print(f"{len(profiled)} of {args.turns} turns profiled", file=sys.stderr)
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    OUTPUT.write_text(json.dumps({"samples": profiled[: args.turns]}) + "\n")


if __name__ == "__main__":
    main()
