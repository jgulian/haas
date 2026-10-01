"""Fetch the Codex files the harness reads from the tag pinned in release.json, and verify them.

`python3 third_party/codex/fetch.py` downloads any missing or changed file into the directory
release.json names; `--check` only verifies what is there.
"""

import hashlib
import json
import sys
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
REPOSITORY = "https://raw.githubusercontent.com/openai/codex"


def problems(release: dict) -> list[str]:
    directory = ROOT / release["directory"]
    found = []
    for name, file in release["files"].items():
        local = directory / name
        if not local.is_file():
            found.append(f"{local} is missing")
        elif hashlib.sha256(local.read_bytes()).hexdigest() != file["sha256"]:
            found.append(f"{local} does not match its SHA-256 in release.json")
    return found


def fetch(release: dict):
    directory = ROOT / release["directory"]
    directory.mkdir(parents=True, exist_ok=True)
    for name, file in release["files"].items():
        local = directory / name
        if (
            local.is_file()
            and hashlib.sha256(local.read_bytes()).hexdigest() == file["sha256"]
        ):
            continue
        url = f"{REPOSITORY}/{release['tag']}/{file['path']}"
        with urllib.request.urlopen(url) as response:
            data = response.read()
        digest = hashlib.sha256(data).hexdigest()
        if digest != file["sha256"]:
            raise RuntimeError(f"{url} has SHA-256 {digest}, not {file['sha256']}")
        temporary = local.with_suffix(local.suffix + ".download")
        temporary.write_bytes(data)
        temporary.replace(local)
        print(f"Fetched {file['path']} at {release['tag']}")


def main():
    release = json.loads((HERE / "release.json").read_text())
    if sys.argv[1:] != ["--check"]:
        fetch(release)
    found = problems(release)
    if found:
        sys.exit("Codex files are not set up; run bun run setup:\n" + "\n".join(found))


if __name__ == "__main__":
    main()
