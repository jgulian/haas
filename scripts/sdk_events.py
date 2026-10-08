#!/usr/bin/env python3
"""Generate the Python SDK's event types from the pinned JSON Schema of the Rust `Event` enum.

Run it with the workspace's environment, `uv run python scripts/sdk_events.py`, after blessing
the schema fixture; `--check` fails instead of writing when the generated file is stale.
"""

import argparse
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCHEMA = ROOT / "tests/fixtures/event_schema.json"
OUTPUT = ROOT / "sdk/python/src/haas/events.py"
HEADER = '''"""The events of a thread's log, as `LogRow.event` decodes them. Start at `Event`.

Generated from `tests/fixtures/event_schema.json`, which pins the Rust `Event` enum in
`src/harness/event.rs`. Do not edit: run `uv run python scripts/sdk_events.py`.
"""'''


def generate(output):
    subprocess.run(
        [
            sys.executable,
            "-m",
            "datamodel_code_generator",
            "--input",
            str(SCHEMA),
            "--input-file-type",
            "jsonschema",
            "--output",
            str(output),
            "--output-model-type",
            "pydantic_v2.BaseModel",
            "--target-python-version",
            "3.11",
            "--custom-file-header",
            HEADER,
            "--use-title-as-name",
            "--use-type-alias",
            "--collapse-root-models",
            "--enum-field-as-literal",
            "all",
            "--use-union-operator",
            "--use-annotated",
            "--field-constraints",
            "--use-field-description",
            "--enable-faux-immutability",
            "--use-double-quotes",
            "--disable-timestamp",
            "--formatters",
            "ruff-check",
            "ruff-format",
        ],
        cwd=ROOT,
        check=True,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--check",
        action="store_true",
        help="Fail if the generated file differs from the checked-in one",
    )
    args = parser.parse_args()

    if not args.check:
        generate(OUTPUT)
        return
    with tempfile.TemporaryDirectory() as directory:
        fresh = Path(directory) / OUTPUT.name
        generate(fresh)
        if fresh.read_text() != OUTPUT.read_text():
            raise SystemExit(
                f"{OUTPUT.relative_to(ROOT)} is stale: run `uv run python scripts/sdk_events.py`"
            )


if __name__ == "__main__":
    main()
