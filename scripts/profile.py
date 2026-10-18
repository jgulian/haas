#!/usr/bin/env python3
"""Profile HaaS: run it with every span it traces recorded, and gather what it recorded into the
timings its diagrams show. A profile is a Chrome trace event file, which Perfetto opens as it
is; `tests/support/sim/profile.py` owns the format.

- `serve`: runs HaaS, as one process running every service or with `--split` as the API, the
  harness manager and the workspace service, prints the API's URL and serves until Ctrl-C or
  SIGTERM, then stops HaaS and writes its profile, to `target/profiles/runs/serve-<time>.json`
  unless `--out` names another path. Each process's raw span trace is kept beside it, as
  `<profile>.<process>.trace.jsonl`.
- `diagrams`: writes the profiles it's given to `target/profiles/diagrams.json`, each as one
  sample of its spans, where `scripts/docs.py` fills every diagram's `{{span}}` templates with
  means over all of them. `--run` first profiles the scripted workloads into
  `target/profiles/runs/` and takes those too:
  the client-tool turn, several turns in a row against HaaS served as `serve` serves it, with
  runs alternating between the harnesses; and the two scenarios `tests/sim/test_vm.py` checks,
  which start and kill their own processes.

Run it with the workspace's environment, as
`uv run --frozen --all-packages --all-extras python scripts/profile.py serve` or
`uv run --frozen --all-packages --all-extras python scripts/profile.py diagrams --run`. Its VMs
boot from the image root the simulation tests use; build their image there first with the
`qemu-image` binary, as `scripts/check.py --sim` does, or the first VM's creation times that
build too.
"""

import argparse
import asyncio
import json
import math
import shutil
import signal
import subprocess
import sys
import tempfile
from collections.abc import Callable, Coroutine
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tests/support"))

from sim import scratch
from sim.diagram import Recorded
from sim.process import BINARIES, Process, run_services
from sim.profile import Span
from sim.turns import client_tool_turn
from sim.vms import vm_crash, vm_life

OUTPUT = ROOT / "target/profiles"
# The samples every diagram's timings average over.
DIAGRAMS = OUTPUT / "diagrams.json"
# Profiled runs, apart from the diagram profiles, which scripts/docs.py publishes.
RUNS = OUTPUT / "runs"
HARNESSES = ("codex", "opencode")
# The services `serve --split` runs as separate processes.
SPLIT = ("api", "harness", "workspace")


def revision() -> str:
    """The commit this checkout has out."""
    return subprocess.run(
        ["git", "rev-parse", "HEAD"],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


def profile(
    workload: Callable[[Path], Coroutine[Any, Any, list[Recorded]]], out: Path
) -> None:
    """Runs `workload` in a fresh directory and writes what it recorded as the profile `out`,
    with each process's raw span trace beside it."""
    with tempfile.TemporaryDirectory() as directory:
        recorded = asyncio.run(workload(Path(directory)))
        spans, unclosed = Span.from_trace(recorded)
        Span.write(spans, out, unclosed=unclosed, revision=revision())
        for trace in Path(directory).glob("*.trace.jsonl"):
            shutil.move(trace, out.with_name(f"{out.stem}.{trace.name}"))


async def until_signalled(processes: dict[str, Process]) -> list[Recorded]:
    """Prints where `processes` serve the API, then waits for Ctrl-C or SIGTERM. It records
    no client marks."""
    url = next(process.url for process in processes.values() if process.serves_api)
    print(f"Serving the API at {url}; stop with Ctrl-C", flush=True)
    stopped = asyncio.Event()
    loop = asyncio.get_running_loop()
    for number in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(number, stopped.set)
    try:
        await stopped.wait()
    finally:
        for number in (signal.SIGINT, signal.SIGTERM):
            loop.remove_signal_handler(number)
    return []


def serve(args: argparse.Namespace) -> None:
    services = SPLIT if args.split else ("all",)
    named = {BINARIES[service]: service for service in services}
    out = args.out or RUNS / f"serve-{datetime.now(UTC):%Y%m%d-%H%M%SZ}.json"
    profile(lambda directory: run_services(named, directory, {}, until_signalled), out)
    print(f"Wrote {out}", file=sys.stderr)


def run_workloads(args: argparse.Namespace) -> list[Path]:
    """Profiles the scripted workloads into RUNS and returns the profiles written."""
    written = []
    runs = math.ceil(args.turns / args.per_run)
    for run in range(runs):
        turns = client_tool_turn(HARNESSES[run % len(HARNESSES)], args.per_run)
        written.append(RUNS / f"turn-{run + 1}.json")
        profile(turns.run, written[-1])
        print(f"{run + 1} of {runs} turn runs profiled", file=sys.stderr)
    for run in range(args.runs):
        for scenario in (vm_life, vm_crash):
            written.append(RUNS / f"{scenario.__name__}-{run + 1}.json")
            profile(scenario(args.harness).run, written[-1])
        print(f"{run + 1} of {args.runs} VM runs profiled", file=sys.stderr)
    return written


def diagrams(args: argparse.Namespace) -> None:
    profiles = list(args.profiles)
    if args.run:
        profiles += run_workloads(args)
    samples = [[span.sample() for span in Span.load(path)] for path in profiles]
    OUTPUT.mkdir(parents=True, exist_ok=True)
    DIAGRAMS.write_text(json.dumps({"samples": samples}) + "\n")
    print(f"Wrote {DIAGRAMS} from {len(samples)} profiles", file=sys.stderr)


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    commands = parser.add_subparsers(dest="command", required=True)
    served = commands.add_parser(
        "serve", help="Serve HaaS and profile it until stopped"
    )
    served.add_argument(
        "--split", action="store_true", help="Run each service as its own process"
    )
    served.add_argument("--out", type=Path, help="Where to write the profile")
    served.set_defaults(handle=serve)
    gather = commands.add_parser(
        "diagrams", help="Gather profiles into diagram timings"
    )
    gather.add_argument("profiles", nargs="*", type=Path, help="Profiles to gather")
    gather.add_argument(
        "--run", action="store_true", help="First profile the scripted workloads"
    )
    gather.add_argument(
        "--turns", type=int, default=40, help="With --run, turns to profile at least"
    )
    gather.add_argument(
        "--per-run", type=int, default=4, help="With --run, turns in each run"
    )
    gather.add_argument(
        "--runs", type=int, default=3, help="With --run, runs of each VM scenario"
    )
    gather.add_argument(
        "--harness", default="codex", help="With --run, the VM scenarios' harness"
    )
    gather.set_defaults(handle=diagrams)
    args = parser.parse_args()
    if args.handle is diagrams and not (args.profiles or args.run):
        parser.error("diagrams needs profiles to gather, or --run")
    scratch.use()

    args.handle(args)


if __name__ == "__main__":
    main()
