#!/usr/bin/env python3
"""Fetch Firecracker, the guest kernel and Codex, and build the harness microVM's root filesystem,
all as release.json pins them, into its `directory`. Every download is checked against its pinned
SHA-256. The root filesystem is named by a hash of its inputs, so a change to any of them builds
a new one and an unchanged one is not built again; a build removes the ones it replaces.
`--check` only validates release.json.

<directory>/
  firecracker              the Firecracker binary
  vmlinux                  the guest kernel
  codex                    the Codex binary, to run it on the host
  rootfs-<id>.ext4         a built root filesystem
  harness.json             the names of the four above, relative to <directory>
  .downloads/<sha256>      downloads, by checksum

Requires curl, git and docker.
"""

import argparse
import hashlib
import json
import shutil
import subprocess
import sys
import tarfile
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
RELEASE = json.loads((HERE / "release.json").read_text())
# The Codex binary's name in its release archive.
CODEX_BINARY = "codex-x86_64-unknown-linux-musl"
# What the root filesystem is built from, beside release.json.
INPUTS = ["Dockerfile", "init", "agent.py"]


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as file:
        for chunk in iter(lambda: file.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def download(directory: Path, pin: dict) -> Path:
    """The pinned file, downloaded once and checked against its checksum."""
    path = directory / ".downloads" / pin["sha256"]
    if path.is_file() and sha256(path) == pin["sha256"]:
        return path
    path.parent.mkdir(parents=True, exist_ok=True)
    partial = path.with_suffix(".partial")
    subprocess.run(["curl", "-fsSL", "-o", partial, pin["url"]], check=True)
    actual = sha256(partial)
    if actual != pin["sha256"]:
        partial.unlink()
        raise SystemExit(f"{pin['url']} has SHA-256 {actual}, not {pin['sha256']}")
    partial.rename(path)
    return path


def install(source: Path, destination: Path) -> None:
    """Copy `source` over `destination` atomically, executable."""
    staged = destination.with_suffix(".staged")
    shutil.copyfile(source, staged)
    staged.chmod(0o755)
    staged.rename(destination)


def extract(archive: Path, member: str, destination: Path) -> None:
    with tarfile.open(archive) as tar:
        file = tar.extractfile(member)
        if file is None:
            raise SystemExit(f"{archive} has no file {member}")
        with destination.open("wb") as out:
            shutil.copyfileobj(file, out)


def rootfs_id() -> str:
    digest = hashlib.sha256((HERE / "release.json").read_bytes())
    for name in INPUTS:
        digest.update(name.encode() + b"\0" + (HERE / name).read_bytes())
    return digest.hexdigest()[:16]


def build_rootfs(directory: Path, codex_archive: Path) -> Path:
    rootfs = directory / f"rootfs-{rootfs_id()}.ext4"
    if rootfs.is_file():
        return rootfs
    tag = f"haas-harness-rootfs:{rootfs_id()}"
    with tempfile.TemporaryDirectory(dir=directory) as context:
        context = Path(context)
        for name in INPUTS:
            shutil.copy(HERE / name, context / name)
        extract(codex_archive, CODEX_BINARY, context / "codex")
        hermes = RELEASE["hermes"]
        subprocess.run(["git", "init", "-q", context / "hermes"], check=True)
        git = ["git", "-C", context / "hermes"]
        subprocess.run(
            [*git, "fetch", "-q", "--depth=1", hermes["repository"], hermes["commit"]],
            check=True,
        )
        subprocess.run([*git, "checkout", "-q", "FETCH_HEAD"], check=True)
        shutil.rmtree(context / "hermes/.git")
        subprocess.run(
            ["docker", "build", "-q", "--target", "pack", "-t", tag, context],
            check=True,
        )
    container = subprocess.run(
        ["docker", "create", tag], check=True, capture_output=True, text=True
    ).stdout.strip()
    try:
        staged = rootfs.with_suffix(".staged")
        subprocess.run(
            ["docker", "cp", f"{container}:/rootfs.ext4", staged], check=True
        )
        staged.rename(rootfs)
    finally:
        subprocess.run(
            ["docker", "rm", "-f", container], check=True, capture_output=True
        )
    return rootfs


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--check", action="store_true", help="Only check that release.json is complete"
    )
    args = parser.parse_args()
    for name in ["firecracker", "kernel", "codex"]:
        for key in ["url", "sha256"]:
            if not RELEASE[name].get(key):
                raise SystemExit(f"release.json pins no {key} for {name}")
    if args.check:
        return

    directory = ROOT / RELEASE["directory"]
    directory.mkdir(parents=True, exist_ok=True)
    firecracker = directory / "firecracker"
    codex = directory / "codex"
    codex_archive = download(directory, RELEASE["codex"])
    with tempfile.TemporaryDirectory(dir=directory) as scratch:
        unpacked = Path(scratch) / "firecracker"
        extract(
            download(directory, RELEASE["firecracker"]),
            RELEASE["firecracker"]["binary"],
            unpacked,
        )
        install(unpacked, firecracker)
        unpacked = Path(scratch) / "codex"
        extract(codex_archive, CODEX_BINARY, unpacked)
        install(unpacked, codex)
    kernel = directory / "vmlinux"
    install(download(directory, RELEASE["kernel"]), kernel)
    rootfs = build_rootfs(directory, codex_archive)
    for replaced in directory.glob("rootfs-*.ext4"):
        if replaced != rootfs:
            replaced.unlink()
    manifest = {
        "firecracker": firecracker.name,
        "kernel": kernel.name,
        "rootfs": rootfs.name,
        "codex": codex.name,
    }
    (directory / "harness.json").write_text(json.dumps(manifest, indent=2) + "\n")
    print(json.dumps(manifest, indent=2))


if __name__ == "__main__":
    try:
        main()
    except subprocess.CalledProcessError as error:
        print(error, file=sys.stderr)
        raise SystemExit(error.returncode) from None
