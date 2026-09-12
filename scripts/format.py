"""Format TypeScript/JSON/Markdown and Python; --check leaves files unchanged."""

import argparse
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--check",
        action="store_true",
        help="Report formatting differences without writing files",
    )
    args = parser.parse_args()
    commands = [
        [
            "bun",
            "x",
            "--bun",
            "prettier@3.6.2",
            "--check" if args.check else "--write",
            "--ignore-path",
            ".gitignore",
            "--cache-location",
            ".haas/cache/prettier",
            "**/*.{ts,js,json,md}",
        ],
        ["uv", "run", "ruff", "format", *(["--check"] if args.check else []), "."],
    ]
    failed = False
    for command in commands:
        try:
            result = subprocess.run(command, cwd=ROOT)
            failed = failed or result.returncode != 0
        except OSError as error:
            print(f"Could not run {command[0]}: {error}", file=sys.stderr)
            failed = True
    raise SystemExit(1 if failed else 0)


if __name__ == "__main__":
    main()
