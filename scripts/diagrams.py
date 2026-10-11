#!/usr/bin/env python3
"""Generate the Mermaid diagrams the Rust docs include, from the code they describe.

Each diagram is a `.mmd` file beside the module whose docs include it. `--check` fails instead of
writing when a checked-in diagram is stale.
"""

import argparse
import sqlite3
from collections.abc import Callable
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCHEMA = ROOT / "src/database/schema.sql"


def schema_diagram() -> str:
    """An entity-relationship diagram of the database schema, read back from SQLite."""
    database = sqlite3.connect(":memory:")
    # Any primary key stands in for the dialect's identity column; the diagram shows only that
    # it is the key.
    database.executescript(
        SCHEMA.read_text().replace("{identity}", "BIGINT PRIMARY KEY")
    )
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


DIAGRAMS: dict[Path, Callable[[], str]] = {
    ROOT / "src/database/schema.mmd": schema_diagram,
}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--check",
        action="store_true",
        help="Fail if a generated diagram differs from the checked-in one",
    )
    args = parser.parse_args()

    stale = []
    for path, generate in DIAGRAMS.items():
        diagram = generate()
        if not args.check:
            path.write_text(diagram)
        elif not path.is_file() or path.read_text() != diagram:
            stale.append(str(path.relative_to(ROOT)))
    if stale:
        raise SystemExit(
            "Stale diagrams, run `python3 scripts/diagrams.py`:\n" + "\n".join(stale)
        )


if __name__ == "__main__":
    main()
