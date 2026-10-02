"""Fetch the Codex files the harness reads, and the codex-cli it runs, from the release pinned in
release.json, and verify them.

`python3 third_party/codex/fetch.py` downloads any missing or changed file into the directory
release.json names, including the codex-cli build for this platform at the release's `binary`
path; `--check` only verifies what is there.
"""

import hashlib
import json
import platform
import sys
import tarfile
import tempfile
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
REPOSITORY = "https://raw.githubusercontent.com/openai/codex"
RELEASES = "https://github.com/openai/codex/releases/download"
ARCHITECTURES = {
    "x86_64": "x86_64",
    "amd64": "x86_64",
    "aarch64": "aarch64",
    "arm64": "aarch64",
}
SYSTEMS = {"Linux": "unknown-linux-musl", "Darwin": "apple-darwin"}


def target(release: dict) -> str:
    """The codex-cli build target for this machine, if the release pins one."""
    architecture = ARCHITECTURES.get(platform.machine().lower())
    system = SYSTEMS.get(platform.system())
    name = f"{architecture}-{system}"
    if (
        architecture is None
        or system is None
        or name not in release["binary"]["archives"]
    ):
        sys.exit(
            f"codex-cli {release['version']} has no pinned build for "
            f"{platform.system()} {platform.machine()}"
        )
    return name


def binary(release: dict) -> Path:
    return ROOT / release["directory"] / release["binary"]["path"]


def stamp(release: dict) -> Path:
    """Records the SHA-256 of the archive the installed binary came from."""
    path = binary(release)
    return path.with_name(path.name + ".archive-sha256")


def problems(release: dict) -> list[str]:
    directory = ROOT / release["directory"]
    found = []
    for name, file in release["files"].items():
        local = directory / name
        if not local.is_file():
            found.append(f"{local} is missing")
        elif hashlib.sha256(local.read_bytes()).hexdigest() != file["sha256"]:
            found.append(f"{local} does not match its SHA-256 in release.json")
    expected = release["binary"]["archives"][target(release)]
    if not binary(release).is_file():
        found.append(f"{binary(release)} is missing")
    elif not stamp(release).is_file() or stamp(release).read_text().strip() != expected:
        found.append(
            f"{binary(release)} is not codex-cli {release['version']} from release.json"
        )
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
    fetch_binary(release)


def fetch_binary(release: dict):
    """Download this platform's codex-cli archive, verify it, and install its executable."""
    name = target(release)
    expected = release["binary"]["archives"][name]
    path = binary(release)
    if (
        path.is_file()
        and stamp(release).is_file()
        and stamp(release).read_text().strip() == expected
    ):
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    url = f"{RELEASES}/{release['tag']}/codex-{name}.tar.gz"
    with tempfile.TemporaryDirectory(dir=path.parent) as scratch:
        archive = Path(scratch) / "codex.tar.gz"
        digest = hashlib.sha256()
        with urllib.request.urlopen(url) as response, archive.open("wb") as out:
            while chunk := response.read(1 << 20):
                digest.update(chunk)
                out.write(chunk)
        if digest.hexdigest() != expected:
            raise RuntimeError(
                f"{url} has SHA-256 {digest.hexdigest()}, not {expected}"
            )
        with tarfile.open(archive) as tar:
            member = tar.getmember(f"codex-{name}")
            source = tar.extractfile(member)
            if source is None:
                raise RuntimeError(f"{url} holds no codex-{name} executable")
            temporary = Path(scratch) / "codex"
            temporary.write_bytes(source.read())
        temporary.chmod(0o755)
        temporary.replace(path)
    stamp(release).write_text(expected + "\n")
    print(f"Fetched codex-cli {release['version']} for {name}")


def main():
    release = json.loads((HERE / "release.json").read_text())
    if sys.argv[1:] != ["--check"]:
        fetch(release)
    found = problems(release)
    if found:
        sys.exit("Codex files are not set up; run bun run setup:\n" + "\n".join(found))


if __name__ == "__main__":
    main()
