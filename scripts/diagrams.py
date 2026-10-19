#!/usr/bin/env python3
"""Generate the Mermaid diagrams the Rust docs link to, from the code they describe.

`scripts/docs.py` runs this before every build. Each diagram is written to `target/diagrams/`,
which `scripts/docs.py` publishes beside the hand-written ones, along with `index.md`, the list
of every diagram that `src/project.rs` includes.
"""

import re
import sqlite3
import subprocess
from collections.abc import Callable
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUTPUT = ROOT / "target/diagrams"
SCHEMA = ROOT / "src/database/schema.sql"
# A `uses` edge in `cargo modules dependencies` output, captured as the top-level modules of its
# two ends.
USES = re.compile(r'"haas::(\w+)[^"]*" -> "haas::(\w+)[^"]*" \[label="uses"')
# A node line for a top-level module, so modules with no edges still show.
MODULE = re.compile(r'^\s*"haas::(\w+)" \[label="[^"|]*mod\|', re.MULTILINE)
# A table's statement in the schema, which ends with the first line that closes it.
TABLE = re.compile(r"^CREATE TABLE .*?^\);", re.MULTILINE | re.DOTALL)
# The line that names a diagram on its own page.
TITLE = re.compile(r"^\s*%% title: (.+)$", re.MULTILINE)


def schema_diagram() -> str:
    """An entity-relationship diagram of the database schema's tables, read back from an
    in-memory SQLite database, which parses them without a Postgres server."""
    database = sqlite3.connect(":memory:")
    # SQLite has no identity columns; the diagram shows only that the column is the key.
    tables = "\n".join(TABLE.findall(SCHEMA.read_text()))
    database.executescript(tables.replace(" GENERATED ALWAYS AS IDENTITY", ""))
    tables = [
        name
        for (name,) in database.execute(
            "SELECT name FROM sqlite_schema WHERE type = 'table' ORDER BY rowid"
        )
    ]
    lines = ["erDiagram"]
    relationships = []
    for table in tables:
        columns = database.execute(f"PRAGMA table_info({table})").fetchall()
        nullable = {
            name for _, name, _, not_null, _, pk in columns if not not_null and not pk
        }
        unique = [
            tuple(
                column
                for _, _, column in database.execute(f"PRAGMA index_info({index})")
            )
            for _, index, is_unique, origin, _ in database.execute(
                f"PRAGMA index_list({table})"
            )
            if is_unique and origin != "pk"
        ]
        keys = {}
        for id_, _, parent, column, _, *_ in database.execute(
            f"PRAGMA foreign_key_list({table})"
        ):
            keys.setdefault(id_, (parent, []))[1].append(column)
        foreign = {column for _, key in keys.values() for column in key}

        lines.append(f"    {table} {{")
        for _, name, kind, _, _, pk in columns:
            markers = [
                marker
                for marker, applies in [
                    ("PK", pk),
                    ("FK", name in foreign),
                    # A key over several columns shows as its relationship's cardinality.
                    ("UK", (name,) in unique),
                ]
                if applies
            ]
            lines.append(f"        {kind} {name} {', '.join(markers)}".rstrip())
        lines.append("    }")

        for parent, key in keys.values():
            many = "|o" if tuple(key) in unique else "}o"
            one = "o|" if nullable.intersection(key) else "||"
            relationships.append(
                f'    {table} {many}--{one} {parent} : "{", ".join(key)}"'
            )
    return "\n".join(lines + relationships) + "\n"


def module_diagram() -> str:
    """Which of the library's top-level modules use which, from `cargo-modules`."""
    graph = subprocess.run(
        [
            "cargo",
            "modules",
            "dependencies",
            "--lib",
            "--no-externs",
            "--no-sysroot",
            "--no-owns",
        ],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    edges = sorted({(user, used) for user, used in USES.findall(graph) if user != used})
    modules = sorted(
        {*MODULE.findall(graph), *(module for edge in edges for module in edge)}
    )
    lines = ["flowchart TD", *(f"    {module}" for module in modules)]
    lines += [f"    {user} --> {used}" for user, used in edges]
    return "\n".join(lines) + "\n"


DIAGRAMS: dict[str, Callable[[], str]] = {
    "schema.mmd": schema_diagram,
    "modules.mmd": module_diagram,
}

# The modules the generated diagrams describe.
GENERATED_OWNERS = {"schema.mmd": "database", "modules.mmd": "crate"}


def index() -> str:
    """A Markdown list of every diagram, the hand-written ones under src/ and the generated
    ones, grouped by the module that owns it, which src/project.rs includes."""
    owned = {}
    for path in sorted((ROOT / "src").rglob("diagrams/*.mmd")):
        module = path.parent.parent.relative_to(ROOT / "src").parts
        owned.setdefault("::".join(module) or "crate", []).append(path)
    for name, owner in GENERATED_OWNERS.items():
        owned.setdefault(owner, []).append(OUTPUT / name)
    lines = []
    for module, paths in sorted(owned.items()):
        links = []
        for path in paths:
            title = TITLE.search(path.read_text())
            text = title.group(1) if title else f"`{path.name}`"
            links.append(f"[{text}](diagram:{path.relative_to(ROOT)})")
        lines.append(f"- `{module}`: {', '.join(links)}")
    return "\n".join(lines) + "\n"


def main():
    OUTPUT.mkdir(parents=True, exist_ok=True)
    for name, generate in DIAGRAMS.items():
        (OUTPUT / name).write_text(generate())
    (OUTPUT / "index.md").write_text(index())


if __name__ == "__main__":
    main()
