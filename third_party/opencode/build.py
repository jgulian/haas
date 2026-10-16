"""Build the pinned, patched OpenCode runtime into this checkout's own `target`.

source.json's `directory` holds the upstream checkout under `upstream` and the binary at its
`binary`, beside a `.build.json` stamp that lets an unchanged build skip rebuilding.
"""

import hashlib
import json
import os
import platform
import shutil
import subprocess
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]


def run(*command: str, cwd: Path, **kwargs):
    return subprocess.run(command, cwd=cwd, check=True, **kwargs)


def install():
    manifest_path = HERE / "source.json"
    source = json.loads(manifest_path.read_text())
    release = json.loads((HERE / "release.json").read_text())
    package = json.loads((ROOT / "package.json").read_text())
    versions = {
        "source": source["version"],
        "release": release["version"],
        "plugin SDK": package["dependencies"]["@opencode-ai/plugin"],
    }
    if len(set(versions.values())) != 1:
        details = ", ".join(f"{name}={version}" for name, version in versions.items())
        raise RuntimeError(f"OpenCode versions must match: {details}")

    system = platform.system().lower()
    arch = {"x86_64": "x64", "amd64": "x64", "aarch64": "arm64", "arm64": "arm64"}.get(
        platform.machine().lower()
    )
    if system not in {"linux", "darwin"} or arch is None:
        raise RuntimeError("Unsupported build platform; use --opencode-bin")

    patches = [HERE / path for path in source["patches"]]
    fingerprint = hashlib.sha256(manifest_path.read_bytes())
    for patch in patches:
        fingerprint.update(patch.read_bytes())
    fingerprint.update(Path(__file__).read_bytes())
    fingerprint.update(run("bun", "--version", cwd=ROOT, capture_output=True).stdout)
    build_id = fingerprint.hexdigest()
    directory = ROOT / source["directory"]
    binary = directory / source["binary"]
    stamp = binary.with_suffix(".build.json")
    if binary.exists() and stamp.exists():
        saved = json.loads(stamp.read_text())
        if saved == {
            "build_id": build_id,
            "sha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
        }:
            print(f"Patched OpenCode {source['version']} is already installed")
            return

    checkout = directory / "upstream"
    if not checkout.exists():
        checkout.parent.mkdir(parents=True, exist_ok=True)
        run("git", "init", str(checkout), cwd=ROOT)
        run("git", "remote", "add", "origin", source["repository"], cwd=checkout)
        run("git", "fetch", "--depth", "1", "origin", source["commit"], cwd=checkout)
        run("git", "checkout", "--detach", "FETCH_HEAD", cwd=checkout)
    head = run(
        "git", "rev-parse", "HEAD", cwd=checkout, capture_output=True, text=True
    ).stdout.strip()
    if head != source["commit"]:
        raise RuntimeError(
            f"Unexpected source revision in {checkout}; move that build directory aside and retry"
        )

    diff = run(
        "git",
        "-c",
        "core.filemode=false",
        "diff",
        "HEAD",
        "--binary",
        cwd=checkout,
        capture_output=True,
    ).stdout
    expected = b"".join(patch.read_bytes() for patch in patches)
    if diff and diff != expected:
        raise RuntimeError(
            f"Unexpected source edits in {checkout}; preserve them elsewhere before rebuilding"
        )
    if not diff:
        run("git", "apply", "--check", *map(str, patches), cwd=checkout)
        run("git", "apply", *map(str, patches), cwd=checkout)

    # Dependencies belong only to this ignored upstream build directory.
    # Native install scripts are unnecessary for the standalone prebuilt assets.
    run(
        "bun",
        "install",
        "--frozen-lockfile",
        "--ignore-scripts",
        "--linker",
        "hoisted",
        cwd=checkout,
    )
    env = {
        **os.environ,
        "OPENCODE_VERSION": source["version"],
        "OPENCODE_CHANNEL": "haas",
    }
    env.pop("OPENCODE_RELEASE", None)
    run(
        "bun",
        "x",
        "--bun",
        f"bun@{source['bun_version']}",
        "run",
        "packages/opencode/script/build.ts",
        "--single",
        "--skip-install",
        "--skip-embed-web-ui",
        cwd=checkout,
        env=env,
    )

    built = checkout / f"packages/opencode/dist/opencode-{system}-{arch}/bin/opencode"
    version = run(
        str(built), "--version", cwd=checkout, capture_output=True, text=True
    ).stdout.strip()
    if version != source["version"]:
        raise RuntimeError(f"Unexpected built OpenCode version: {version}")
    binary.parent.mkdir(parents=True, exist_ok=True)
    temporary = binary.with_suffix(".build")
    try:
        shutil.copy2(built, temporary)
        temporary.replace(binary)
    finally:
        temporary.unlink(missing_ok=True)
    stamp.write_text(
        json.dumps(
            {
                "build_id": build_id,
                "sha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
            }
        )
        + "\n"
    )
    print(f"Installed patched OpenCode at {binary}")


if __name__ == "__main__":
    install()
