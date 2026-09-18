"""Fetch a reproducible sample or analyze a local share-codex JSONL file."""

import argparse
import hashlib
import json
from collections import Counter
from pathlib import Path

from .datasets import fetch, sessions, tool_calls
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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    download = commands.add_parser("fetch")
    download.add_argument("--limit", type=int, default=100)
    download.add_argument("--destination", type=Path, default=Path("benchmark/data"))
    analysis = commands.add_parser("analyze")
    analysis.add_argument("source", type=Path)
    analysis.add_argument(
        "--output", type=Path, default=Path("benchmark/reports/share-codex")
    )
    frequency = commands.add_parser("frequency")
    frequency.add_argument("source", type=Path, help="commands.jsonl from analyze")
    frequency.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()

    if args.action == "fetch":
        print(fetch(args.destination, args.limit))
    elif args.action == "frequency":
        data = build_frequency(args.source, args.output)
        print(
            f"{data['total_commands']} commands; report: {args.output / 'frequency.html'}"
        )
    else:
        summary = analyze(args.source, args.output)
        print(
            json.dumps(
                {
                    k: summary[k]
                    for k in ("sessions", "tool_calls", "shell_calls", "parse_status")
                },
                indent=2,
            )
        )
