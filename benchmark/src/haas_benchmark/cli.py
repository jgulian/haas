"""Fetch a reproducible sample or analyze a local share-codex JSONL file."""

import argparse
import hashlib
import json
import shutil
import tempfile
from collections import Counter
from pathlib import Path

from .datasets import DATASETS, fetch, sessions, tool_calls
from .frequency import build_frequency
from .shell import decompose_command


def analyze(source: Path, output: Path) -> dict:
    output.mkdir(parents=True, exist_ok=True)
    tools = Counter()
    executables = Counter()
    operators = Counter()
    statuses = Counter()
    command_counts = Counter()
    session_count = 0
    shell_count = 0

    with (output / "commands.jsonl").open("w") as records:
        for session in sessions(source):
            session_count += 1

            for call in tool_calls(session):
                tools[call["tool"]] += 1
                if not call["is_shell"]:
                    continue

                shell_count += 1
                command = call["command"]
                if call["arguments_error"]:
                    parsed = {
                        "status": "unsupported_arguments",
                        "error": call["arguments_error"] or "command is not a string",
                    }
                else:
                    parsed = decompose_command(command, call["shell"])

                statuses[parsed["status"]] += 1
                if parsed["status"] == "parsed":
                    commands = parsed["commands"]
                    command_counts[str(len(commands))] += 1
                    executables.update(
                        c["executable"] for c in commands if c["executable"]
                    )
                    operators.update(o["operator"] for o in parsed["operators"])

                records.write(json.dumps({**call, "analysis": parsed}) + "\n")

    digest = hashlib.sha256()
    with source.open("rb") as data:
        for chunk in iter(lambda: data.read(1024 * 1024), b""):
            digest.update(chunk)

    summary = {
        "source": str(source),
        "source_sha256": digest.hexdigest(),
        "sessions": session_count,
        "tool_calls": sum(tools.values()),
        "shell_calls": shell_count,
        "parse_status": dict(statuses),
        "tools": dict(tools.most_common()),
        "executables": dict(executables.most_common()),
        "operators": dict(operators.most_common()),
        "commands_per_parsed_call": dict(command_counts),
    }
    (output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")

    lines = [
        "# Shell command analysis",
        "",
        f"Sessions: {session_count}; tool calls: {sum(tools.values())}; shell calls: {shell_count}.",
        "",
        "Static syntax counts, not evidence of execution or success. Commands inside branches, functions, loops and substitutions are counted once as written. Quoted shell scripts and interpreter code remain opaque arguments. Missing shell identity is not inferred. Unsupported syntax is excluded from command totals and retained in commands.jsonl.",
        "",
    ]
    for title, counts in (
        ("Parse coverage", statuses),
        ("Tools", tools),
        ("Executables (top 40)", dict(executables.most_common(40))),
        ("Shell operators", operators),
        ("Commands per parsed call", command_counts),
    ):
        lines.extend([f"## {title}", "", "| Item | Count |", "| --- | ---: |"])
        for name, count in counts.items():
            label = str(name).replace("|", "&#124;").replace("\n", "\\n")
            lines.append(f"| {label} | {count} |")
        lines.append("")

    (output / "analysis.md").write_text("\n".join(lines))
    return summary


def analyze_all(output: Path, limit: int | None = None) -> dict:
    """Fetch every registered dataset and retain separate and combined reports."""
    output.mkdir(parents=True, exist_ok=True)
    results = {}
    errors = {}

    with (output / "commands.jsonl").open("w") as combined:
        for name in DATASETS:
            print(
                f"Fetching and analyzing {name} ({'all sessions' if limit is None else f'up to {limit} sessions'})...",
                flush=True,
            )
            try:
                source = fetch(output / "data", limit, name)
                report = output / name
                summary = analyze(source, report)
                build_frequency(report / "commands.jsonl", report / "frequency")
                results[name] = summary

                with (report / "commands.jsonl").open() as commands:
                    shutil.copyfileobj(commands, combined)
            except Exception as error:  # noqa: BLE001 - isolate dataset failures and exit nonzero
                errors[name] = str(error)
                print(f"{name} failed: {error}", flush=True)

    build_frequency(output / "commands.jsonl", output / "frequency")
    result = {"limit_per_dataset": limit, "datasets": results, "errors": errors}
    (output / "summary.json").write_text(json.dumps(result, indent=2) + "\n")
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    download = commands.add_parser("fetch")
    download.add_argument("--dataset", choices=DATASETS, default="share-codex")
    download.add_argument("--limit", type=int, default=None)
    download.add_argument("--destination", type=Path, default=Path("benchmark/data"))
    analysis = commands.add_parser("analyze")
    analysis.add_argument(
        "source", type=Path, nargs="?", help="Local JSONL; omit to fetch all datasets"
    )
    analysis.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Optional maximum sessions per dataset; default: all sessions",
    )
    analysis.add_argument(
        "--output",
        type=Path,
        help="Report directory; defaults to a new directory under /tmp",
    )
    frequency = commands.add_parser("frequency")
    frequency.add_argument("source", type=Path, help="commands.jsonl from analyze")
    frequency.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()

    if args.action == "fetch":
        print(fetch(args.destination, args.limit, args.dataset))
    elif args.action == "frequency":
        data = build_frequency(args.source, args.output)
        print(
            f"{data['total_commands']} commands; report: {args.output / 'frequency.html'}"
        )
    else:
        if args.limit is not None and args.limit < 1:
            parser.error("--limit must be positive")
        output = args.output or Path(tempfile.mkdtemp(prefix="haas-analysis-"))
        if args.source is None:
            result = analyze_all(output, args.limit)
            print(f"Reports: {output}")
            if result["errors"]:
                raise SystemExit(1)
            return

        summary = analyze(args.source, output)
        build_frequency(output / "commands.jsonl", output / "frequency")
        print(f"Reports: {output}")
        print(
            json.dumps(
                {
                    k: summary[k]
                    for k in ("sessions", "tool_calls", "shell_calls", "parse_status")
                },
                indent=2,
            )
        )
