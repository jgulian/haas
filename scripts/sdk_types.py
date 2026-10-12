#!/usr/bin/env python3
"""Generate the Python SDK's wire types from the pinned schemas of the Rust types: the thread log's
events from the `Event` enum's JSON Schema, and the API's bodies and websocket messages from its
OpenAPI description.

Run it with the workspace's environment, `uv run python scripts/sdk_types.py`, after blessing
the fixtures; `--check` fails instead of writing when a generated file is stale.
"""

import argparse
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PACKAGE = ROOT / "sdk/python/src/haas"
COMMAND = "uv run python scripts/sdk_types.py"
# Each generated module, by its file name: its source fixture, its type and its header.
MODULES = {
    "events.py": (
        "tests/fixtures/event_schema.json",
        "jsonschema",
        f'''"""The events of a thread's log, as `LogRow.event` decodes them. Start at `Event`.

Generated from `tests/fixtures/event_schema.json`, which pins the Rust `Event` enum in
`src/harness/event.rs`. Do not edit: run `{COMMAND}`.
"""''',
    ),
    "_api.py": (
        "tests/fixtures/openapi.json",
        "openapi",
        f'''"""The API's request and response bodies and the responder websocket's messages.

Generated from `tests/fixtures/openapi.json`, which pins the OpenAPI description derived in
`src/api/mod.rs`. Do not edit: run `{COMMAND}`.
"""''',
    ),
}


def generate(schema, kind, header, output):
    subprocess.run(
        [
            sys.executable,
            "-m",
            "datamodel_code_generator",
            "--input",
            str(ROOT / schema),
            "--input-file-type",
            kind,
            "--output",
            str(output),
            "--output-model-type",
            "pydantic_v2.BaseModel",
            "--target-python-version",
            "3.11",
            "--custom-file-header",
            header,
            "--use-title-as-name",
            "--use-type-alias",
            "--collapse-root-models",
            "--enum-field-as-literal",
            "all",
            "--use-union-operator",
            "--use-annotated",
            "--field-constraints",
            "--use-field-description",
            "--use-schema-description",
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
        help="Fail if a generated file differs from the checked-in one",
    )
    args = parser.parse_args()

    for name, (schema, kind, header) in MODULES.items():
        output = PACKAGE / name
        if not args.check:
            generate(schema, kind, header, output)
            continue
        with tempfile.TemporaryDirectory() as directory:
            fresh = Path(directory) / name
            generate(schema, kind, header, fresh)
            if fresh.read_text() != output.read_text():
                raise SystemExit(
                    f"{output.relative_to(ROOT)} is stale: run `{COMMAND}`"
                )


if __name__ == "__main__":
    main()
