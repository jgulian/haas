#!/usr/bin/env python3
"""Profile HaaS along its diagrams: run a diagram's scenarios on real HaaS several times, cut
every run's spans into samples, and write each profile's samples to
`target/profiles/<profile>.json`, the profile a diagram's `%% profile:` names. The docs fill a
diagram's `{{span}}` templates with means over its profile's samples.

- `turn`: the client-tool turn several turns in a row, keeping every turn after a workspace's
  first (which waits for its VM to be built), from its message's `send` to the next, as
  `turn`. Runs alternate between the harnesses.
- `vm`: the two scenarios `tests/sim/test_vm.py` checks, as one profile per flow, `vm-<flow>`.
  Each sample also has an `e2e` span covering all of it. The flows, and the window each sample
  covers: `create`, from the start of building the VM to the end of marking the workspace
  ready; `save`, each request the running VM answers; `hibernate`, from deciding to rest to the
  end of releasing the lease; `wake` and `restore`, from fetching the save's manifest to the
  end of waking the VM, from a hibernation or from a save taken while it ran.

Run it with the workspace's environment, as `uv run python scripts/profile.py turn` or
`uv run python scripts/profile.py vm --runs 3`. Its VMs boot from the image root the
simulation tests use; build their image there first with the `qemu-image` binary, as
`scripts/check.py --sim` does, or the first VM's creation times that build too.
"""

import argparse
import asyncio
import json
import sys
import tempfile
from collections.abc import Callable
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tests/support"))

from sim import scratch
from sim.diagram import Mark, Recorded
from sim.profile import spans
from sim.scenario import Scenario
from sim.turns import client_tool_turn
from sim.vms import vm_crash, vm_life

OUTPUT = ROOT / "target/profiles"
HARNESSES = ("codex", "opencode")
# Room for the rounding between a span's start and its window's, in seconds.
SLACK = 1e-6


def recorded(scenario: Scenario) -> list[Recorded]:
    """One run of `scenario` in a fresh directory."""
    with tempfile.TemporaryDirectory() as directory:
        return asyncio.run(scenario.run(Path(directory)))


def turns(record: list[Recorded]) -> list[list[Recorded]]:
    """A run's record cut into turns, each from its message's `send` to the next."""
    sends = sorted(
        entry.time for entry in record if entry.mark == Mark("client", "send")
    )
    return [
        [
            entry
            for entry in record
            if start <= entry.time and (end is None or entry.time < end)
        ]
        for start, end in zip(sends, [*sends[1:], None], strict=True)
    ]


def windows(found: list[dict], start: str, end: str) -> list[tuple[float, float]]:
    """For each `start` span, the window from its start to the end of the first `end` span
    that ends no earlier than it. A window another `start` span opens inside of, as a failed
    build's retry does, is left out."""
    openings = [span for span in found if span["span"] == start]
    closings = sorted(span["end"] for span in found if span["span"] == end)
    found_windows = []
    for opening in openings:
        finish = next((stop for stop in closings if stop >= opening["end"]), None)
        retried = any(
            opening["start"] < other["start"] < (finish or 0) for other in openings
        )
        if finish is not None and not retried:
            found_windows.append((opening["start"], finish))
    return found_windows


def sample(found: list[dict], window: tuple[float, float]) -> list[dict]:
    """The spans inside `window`, timed from its start, and `e2e`, the whole window."""
    begin, finish = window
    return [{"span": "e2e", "start": 0.0, "end": finish - begin}] + [
        {**span, "start": span["start"] - begin, "end": span["end"] - begin}
        for span in found
        if span["start"] >= begin - SLACK and span["end"] <= finish + SLACK
    ]


def vm_flows(found: list[dict]) -> dict[str, list[list[dict]]]:
    """A VM run's samples, by profile."""
    cut = {
        f"vm-{flow}": [sample(found, window) for window in windows(found, start, end)]
        for flow, start, end in [
            ("create", "holder::build", "workspace_lease::mark_ready"),
            ("save", "holder::answer_running", "holder::answer_running"),
            ("hibernate", "holder::rest", "workspace_lease::release"),
        ]
    }
    woken = [
        sample(found, window)
        for window in windows(found, "save::fetch", "holder::wake")
    ]
    hibernated = [
        any(span["span"] == "holder::hibernated" for span in taken) for taken in woken
    ]
    cut["vm-wake"] = [taken for taken, hit in zip(woken, hibernated) if hit]
    cut["vm-restore"] = [taken for taken, hit in zip(woken, hibernated) if not hit]
    return cut


def profile_turns(args: argparse.Namespace) -> dict[str, list[list[dict]]]:
    profiled: list[list[dict]] = []
    run = 0
    while len(profiled) < args.turns:
        harness = HARNESSES[run % len(HARNESSES)]
        record = recorded(client_tool_turn(harness, turns=args.per_run + 1))
        profiled += [spans(turn) for turn in turns(record)[1:]]
        run += 1
        print(f"{len(profiled)} of {args.turns} turns profiled", file=sys.stderr)
    return {"turn": profiled[: args.turns]}


def profile_vms(args: argparse.Namespace) -> dict[str, list[list[dict]]]:
    profiled: dict[str, list[list[dict]]] = {}
    for run in range(args.runs):
        for scenario in (vm_life, vm_crash):
            for flow, samples in vm_flows(
                spans(recorded(scenario(args.harness)))
            ).items():
                profiled.setdefault(flow, []).extend(samples)
        print(f"{run + 1} of {args.runs} runs profiled", file=sys.stderr)
    return profiled


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    diagrams = parser.add_subparsers(dest="diagram", required=True)
    turn = diagrams.add_parser("turn", help="Profile repeated turns")
    turn.add_argument("--turns", type=int, default=40, help="Repeated turns to profile")
    turn.add_argument(
        "--per-run", type=int, default=4, help="Repeated turns in each run"
    )
    turn.set_defaults(profile=profile_turns)
    vm = diagrams.add_parser("vm", help="Profile a workspace VM's claims")
    vm.add_argument("--runs", type=int, default=3, help="Runs of each scenario")
    vm.add_argument("--harness", default="codex", help="The thread's harness")
    vm.set_defaults(profile=profile_vms)
    args = parser.parse_args()
    scratch.use()

    profile: Callable[[argparse.Namespace], dict[str, list[list[dict]]]] = args.profile
    OUTPUT.mkdir(parents=True, exist_ok=True)
    for name, samples in profile(args).items():
        (OUTPUT / f"{name}.json").write_text(json.dumps({"samples": samples}) + "\n")


if __name__ == "__main__":
    main()
