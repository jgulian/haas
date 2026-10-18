#!/usr/bin/env python3
"""Profile HaaS: run it with every span it traces recorded, and cut what it recorded into the
timings its diagrams show. A profile is a Chrome trace event file, which Perfetto opens as it
is; `tests/support/sim/profile.py` owns the format and the cutting.

- `serve`: runs HaaS, as one process running every service or with `--split` as the API, the
  harness manager and the workspace service, prints the API's URL and serves until Ctrl-C or
  SIGTERM, then stops HaaS and writes its profile, to `target/profiles/runs/serve-<time>.json`
  unless `--out` names another path. Each process's raw span trace is kept beside it, as
  `<profile>.<process>.trace.jsonl`.
- `diagrams`: cuts profiles into the samples each diagram profile averages over, and writes them
  to `target/profiles/<profile>.json`, where a diagram's `%% profile:` names its profile and
  `scripts/docs.py` fills its `{{span}}` templates with means over the samples. `turn` holds the
  profiles' turns and `vm-<flow>` their VM flows, as Span.turns and Span.vm_flows cut them.
  `--run` first profiles the scripted workloads into `target/profiles/runs/` and cuts those too:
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
    """Profiles the scripted workloads into RUNS and returns the profiles written. Each turn
    run's first turn waits for its VM to be built, so it runs one turn more than it keeps."""
    written = []
    runs = math.ceil(args.turns / args.per_run)
    for run in range(runs):
        turns = client_tool_turn(HARNESSES[run % len(HARNESSES)], args.per_run + 1)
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
    samples: dict[str, list[list[dict]]] = {"turn": []}
    for path in profiles:
        spans = Span.load(path)
        samples["turn"] += Span.turns(spans)
        for name, taken in Span.vm_flows(spans).items():
            samples.setdefault(name, []).extend(taken)
    OUTPUT.mkdir(parents=True, exist_ok=True)
    for name, taken in samples.items():
        (OUTPUT / f"{name}.json").write_text(json.dumps({"samples": taken}) + "\n")
        print(f"{name}: {len(taken)} samples", file=sys.stderr)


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
    cut = commands.add_parser("diagrams", help="Cut profiles into diagram timings")
    cut.add_argument("profiles", nargs="*", type=Path, help="Profiles to cut")
    cut.add_argument(
        "--run", action="store_true", help="First profile the scripted workloads"
    )
    cut.add_argument(
        "--turns", type=int, default=40, help="With --run, turns to profile at least"
    )
    cut.add_argument(
        "--per-run", type=int, default=4, help="With --run, turns kept from each run"
    )
    cut.add_argument(
        "--runs", type=int, default=3, help="With --run, runs of each VM scenario"
    )
    cut.add_argument(
        "--harness", default="codex", help="With --run, the VM scenarios' harness"
    )
    cut.set_defaults(handle=diagrams)
    args = parser.parse_args()
    if args.handle is diagrams and not (args.profiles or args.run):
        parser.error("diagrams needs profiles to cut, or --run")
    scratch.use()

    args.handle(args)


if __name__ == "__main__":
    main()
