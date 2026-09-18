"""Group syntactic commands without executing or expanding their arguments."""

import html
import json
import shlex
from collections import Counter, defaultdict
from pathlib import Path, PurePosixPath

# Values that describe behavior are preserved; data operands are replaced.
VALUE_OPTIONS = {
    "head": "-n -c --lines --bytes",
    "tail": "-n -c --lines --bytes --sleep-interval",
    "rg": "-A -B -C -m -j --after-context --before-context --context --max-count --threads -t -T --type --type-not --sort --sortr --color --colors --max-depth",
    "grep": "-A -B -C -m --after-context --before-context --context --max-count",
    "find": "-maxdepth -mindepth -type -mtime -mmin -size -perm",
    "nl": "-b -n -w -v -i",
    "curl": "-X --request --max-time --connect-timeout --retry --retry-delay -w --write-out",
    "sort": "-k -t --key --field-separator",
    "cut": "-d -f -c --delimiter --fields --characters",
    "ls": "--sort --color --time-style --format",
    "git": "--format --pretty --max-count -n --depth",
    "pytest": "--maxfail --tb",
    "python": "-m -W -X",
    "python3": "-m -W -X",
    "node": "--input-type",
    "chmod": "",
}
INPUT_OPTIONS = {
    "rg": "-e --regexp -f --file -g --glob --iglob --ignore-file",
    "grep": "-e --regexp -f --file --include --exclude",
    "sed": "-e --expression -f --file",
    "curl": "-o --output --url -d --data --data-raw --data-binary --data-urlencode -F --form -H --header -A --user-agent -u --user --proxy",
    "find": "-name -iname -path -ipath -regex -iregex",
    "git": "-C --git-dir --work-tree -m --message",
    "python": "-c",
    "python3": "-c",
    "node": "-e --eval -p --print",
    "perl": "-e",
    "sh": "-c",
    "bash": "-c",
    "sort": "-o --output",
    "pandoc": "-o --output",
}
SUBCOMMANDS = {
    "git": "status diff log show add commit checkout switch branch clone fetch pull push restore reset rev-parse ls-files ls-tree config worktree remote tag",
    "lake": "build env lean update exe test clean",
    "uv": "run pip sync add remove lock venv python tool install list freeze show",
    "npm": "run build test install ci exec start lint",
    "pnpm": "run build test install exec dev lint",
    "cargo": "build test check run fmt clippy clean metadata",
    "gradlew": "test build check assemble clean tasks",
    "pip": "install list freeze show download",
    "elan": "toolchain install list show default",
    "huggingface-cli": "download upload login whoami",
    "brew": "install info list",
}
RULES = (
    "Option spelling, order, repetition and recognized setting values are exact; "
    "short-option bundles are not expanded or sorted. Positional operands become "
    "<arg>; recognized data-bearing option values become <input>. Recognized "
    "subcommands are retained. Unknown option values are treated as positional "
    "operands, so normalization is heuristic, not a full CLI grammar. Redirections "
    "and environment assignments are excluded from these argument signatures. "
    "Counts describe syntax, including nested substitutions, not executions."
)


def signature(words: list[str]) -> list[str]:
    if not words:
        return []

    name = PurePosixPath(words[0]).name.lstrip(".")
    values = set(VALUE_OPTIONS.get(name, "").split())
    inputs = set(INPUT_OPTIONS.get(name, "").split())
    subcommands = set(SUBCOMMANDS.get(name, "").split())
    result = [words[0]]
    positional_started = False
    options_ended = False
    index = 1

    while index < len(words):
        word = words[index]
        if word == "--" and not options_ended:
            result.append(word)
            options_ended = True
        elif not options_ended and word.startswith("-") and word != "-":
            option, separator, value = word.partition("=")
            if separator:
                result.append(option + "=" + ("<input>" if option in inputs else value))
            elif word in values | inputs and index + 1 < len(words):
                result.extend([word, "<input>" if word in inputs else words[index + 1]])
                index += 1
            elif len(word) > 2 and word[:2] in inputs and not word.startswith("--"):
                result.append(word[:2] + "<input>")
            else:
                result.append(word)
        elif not options_ended and not positional_started and word in subcommands:
            result.append(word)
        else:
            result.append("<arg>")
            positional_started = True
        index += 1

    return result


def build_frequency(source: Path, output: Path) -> dict:
    groups = defaultdict(Counter)
    statuses = Counter()
    skipped = 0

    with source.open() as stream:
        for line in stream:
            record = json.loads(line)
            analysis = record["analysis"]
            statuses[analysis["status"]] += 1
            if analysis["status"] != "parsed":
                continue

            for command in analysis["commands"]:
                words = command["words"]
                if not words:
                    skipped += 1
                    continue
                groups[words[0]][tuple(signature(words))] += 1

    total = sum(sum(variants.values()) for variants in groups.values())
    rows = []
    for name, variants in sorted(
        groups.items(), key=lambda item: (-sum(item[1].values()), item[0])
    ):
        count = sum(variants.values())
        rows.append(
            {
                "command": name,
                "count": count,
                "percent": count / total * 100 if total else 0,
                "variants": [
                    {
                        "argv": list(argv),
                        "signature": shlex.join(argv),
                        "count": frequency,
                        "percent_of_command": frequency / count * 100,
                    }
                    for argv, frequency in variants.most_common()
                ],
            }
        )

    data = {
        "source": str(source),
        "rules": RULES,
        "parse_status": dict(statuses),
        "total_commands": total,
        "assignment_only_commands_excluded": skipped,
        "commands": rows,
    }
    output.mkdir(parents=True, exist_ok=True)
    (output / "frequency.json").write_text(json.dumps(data, indent=2) + "\n")

    markdown = [
        "# Command and option frequency",
        "",
        RULES,
        "",
        f"{total:,} command occurrences across {len(rows)} executable names.",
        "",
        "| Command | Count | Share |",
        "| --- | ---: | ---: |",
    ]
    panels = []
    for row in rows:
        name = html.escape(row["command"])
        markdown.append(f"| {name} | {row['count']} | {row['percent']:.2f}% |")
        children = []
        for variant in row["variants"]:
            children.append(
                f"<tr><td><code>{html.escape(variant['signature'])}</code></td>"
                f"<td>{variant['count']}</td><td>{variant['percent_of_command']:.2f}%</td></tr>"
            )
        panels.append(
            f"<details><summary><strong>{name}</strong><span>{row['count']:,} calls · "
            f"{row['percent']:.2f}% overall · {len(row['variants'])} variants</span></summary>"
            "<table><thead><tr><th>Exact option signature / normalized inputs</th>"
            "<th>Count</th><th>Within command</th></tr></thead><tbody>"
            + "".join(children)
            + "</tbody></table></details>"
        )

    for row in rows:
        markdown.extend(
            [
                "",
                f"## {row['command']} ({row['count']})",
                "",
                "| Option signature | Count | Within command |",
                "| --- | ---: | ---: |",
            ]
        )
        for variant in row["variants"]:
            label = html.escape(variant["signature"]).replace("|", "&#124;")
            markdown.append(
                f"| <code>{label}</code> | {variant['count']} | {variant['percent_of_command']:.2f}% |"
            )

    page = """<!doctype html><meta charset="utf-8"><title>Command frequency</title>
<style>body{font:16px system-ui;margin:32px auto;max-width:1200px;padding:0 24px;color:#202936}
summary{cursor:pointer;padding:14px;background:#eef2f7;display:flex;justify-content:space-between;gap:20px}
details{margin:8px 0}table{width:100%;border-collapse:collapse}td,th{padding:9px;text-align:left;border-bottom:1px solid #ddd}
td:first-child{overflow-wrap:anywhere}code{white-space:pre-wrap}button{padding:8px;margin:8px}p{line-height:1.6}</style>
<h1>Command and option frequency</h1>"""
    page += f"<p>{total:,} command occurrences · {len(rows)} executable names. Expand a command to see its option variants.</p><p>{html.escape(RULES)}</p>"
    page += "<button onclick=\"document.querySelectorAll('details').forEach(d=>d.open=true)\">Expand all</button><button onclick=\"document.querySelectorAll('details').forEach(d=>d.open=false)\">Collapse all</button>"
    page += "".join(panels)
    (output / "frequency.html").write_text(page)
    (output / "frequency.md").write_text("\n".join(markdown) + "\n")
    return data
