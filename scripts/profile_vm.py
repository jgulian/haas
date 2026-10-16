#!/usr/bin/env python3
"""Profile a workspace VM's claims along their diagrams. Runs the two scenarios
`tests/sim/test_vm.py` checks, several times each, cuts every run's spans into one sample per
flow, and writes each flow's samples to `target/profiles/vm-<flow>.json`, the profiles the
holder's diagrams name. The docs fill their `{{span}}` templates with means over these samples.
Each sample also has an `e2e` span covering all of it, the flow from end to end.

The flows, and the window each sample covers:
- `create`: from the start of building the VM to the end of marking the workspace ready.
- `save`: each request the running VM answers, from start to end.
- `hibernate`: from deciding to rest to the end of releasing the lease.
- `wake` and `restore`: from fetching the save's manifest to the end of waking the VM, from a
  hibernation or from a save taken while it ran.

Run it with the workspace's environment, as `uv run python scripts/profile_vm.py --runs 3`.
Its VMs boot from the image root the simulation tests use; build their image there first with
the `qemu-image` binary, as `scripts/check.py --sim` does, or `create` times that build too.
"""

import argparse
import asyncio
import json
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tests/support"))

from sim.profile import spans
from sim.vms import vm_crash, vm_life

OUTPUT = ROOT / "target/profiles"
# Room for the rounding between a span's start and its window's, in seconds.
SLACK = 1e-6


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


def flows(found: list[dict]) -> dict[str, list[list[dict]]]:
    """A run's samples, by flow."""
    cut = {
        flow: [sample(found, window) for window in windows(found, start, end)]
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
    cut["wake"] = [taken for taken, hit in zip(woken, hibernated) if hit]
    cut["restore"] = [taken for taken, hit in zip(woken, hibernated) if not hit]
    return cut


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--runs", type=int, default=3, help="Runs of each scenario to profile"
    )
    parser.add_argument("--harness", default="codex", help="The thread's harness")
    args = parser.parse_args()

    profiled: dict[str, list[list[dict]]] = {}
    for run in range(args.runs):
        for scenario in (vm_life, vm_crash):
            with tempfile.TemporaryDirectory() as directory:
                recorded = asyncio.run(scenario(args.harness).run(Path(directory)))
            for flow, samples in flows(spans(recorded)).items():
                profiled.setdefault(flow, []).extend(samples)
        print(f"{run + 1} of {args.runs} runs profiled", file=sys.stderr)
    OUTPUT.mkdir(parents=True, exist_ok=True)
    for flow, samples in profiled.items():
        (OUTPUT / f"vm-{flow}.json").write_text(json.dumps({"samples": samples}) + "\n")


if __name__ == "__main__":
    main()
