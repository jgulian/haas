"""`python -m haas.replay`: summarize a package, or replay one against a haas server and write
its report. Run with `--help` for the commands."""

import argparse
import asyncio
import logging
from pathlib import Path

from .._client import Haas
from ._package import Package
from ._replayer import replay


async def _run(args: argparse.Namespace) -> None:
    routes = dict(route.split("=", 1) for route in args.route)
    async with Haas(args.haas) as client:
        report = await replay(
            client,
            Package(args.package),
            routes=routes,
            paced=not args.compressed,
            strict=args.strict,
            cut_s=None if args.minutes is None else args.minutes * 60,
        )
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(report.model_dump_json(indent=2) + "\n")
    print(report.summary())


def main() -> None:
    parser = argparse.ArgumentParser(prog="python -m haas.replay", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    summary = commands.add_parser("summary", help="Print what a package holds")
    summary.add_argument("package", type=Path)
    run = commands.add_parser("run", help="Replay a package and write its report")
    run.add_argument("package", type=Path)
    run.add_argument("--haas", required=True, help="The haas API's URL")
    run.add_argument(
        "--route",
        action="append",
        default=[],
        help="An external service's route and what answers it, as ip:port=host:port",
    )
    run.add_argument(
        "--compressed",
        action="store_true",
        help="Send each response as soon as its thread asks, not after its generation time",
    )
    run.add_argument(
        "--strict", action="store_true", help="End the replay at its first desync"
    )
    run.add_argument(
        "--minutes",
        type=float,
        help="Replay only the responses begun in the run's first this many minutes",
    )
    run.add_argument(
        "--out", type=Path, required=True, help="Where to write the report's JSON"
    )
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    if args.command == "summary":
        print(Package(args.package).summary())
    else:
        asyncio.run(_run(args))


if __name__ == "__main__":
    main()
