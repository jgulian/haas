#!/usr/bin/env python3
"""Run formatting, type checks, and fast tests; opt into external runtimes explicitly."""

import argparse
import os
import shlex
import shutil
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PYTHON = ["uv", "run", "--frozen", "--all-packages", "--all-extras"]
PYTEST = [*PYTHON, "pytest", "-c", "sdk/python/pyproject.toml"]
PYTHON_SOURCES = [
    "sdk/python",
    "benchmark/src",
    "tests/autogen",
    "scripts",
    "third_party/opencode/build.py",
]


def run(command):
    print(f"\n$ {shlex.join(command)}", flush=True)
    subprocess.run(command, cwd=ROOT, check=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--opencode",
        action="store_true",
        help="Also run real OpenCode with scripted VMs (requires bun run setup)",
    )
    parser.add_argument(
        "--docker",
        action="store_true",
        help="Also run Python container integrations (requires Docker)",
    )
    parser.add_argument(
        "--qemu",
        action="store_true",
        help="Also run real QEMU integrations; implies --opencode, requires HAAS_QEMU_IMAGE",
    )
    args = parser.parse_args()
    opencode = args.opencode or args.qemu

    for executable in ["cargo", "bun", "uv"]:
        if shutil.which(executable) is None:
            parser.error(f"{executable} must be installed and on PATH")
    if opencode and not os.access(ROOT / ".haas/bin/opencode", os.X_OK):
        parser.error("OpenCode is missing; run bun run setup first")
    if args.docker:
        if shutil.which("docker") is None:
            parser.error("Docker must be installed and on PATH")
        run(["docker", "info"])
    if args.qemu:
        image = os.environ.get("HAAS_QEMU_IMAGE")
        if not image:
            parser.error("Set HAAS_QEMU_IMAGE to a prepared guest image directory")
        image = Path(image).resolve()
        for name in ["base.qcow2", "seed.img", "id_ed25519", "metadata.json"]:
            if not (image / name).is_file():
                parser.error(f"Missing QEMU image file: {image / name}")
        os.environ["HAAS_QEMU_IMAGE"] = str(image)
        for executable in ["qemu-system-x86_64", "qemu-img", "ssh", "scp"]:
            if shutil.which(executable) is None:
                parser.error(f"{executable} must be on PATH for --qemu")

    run(["cargo", "fmt", "--all", "--", "--check"])
    run(
        [
            "cargo",
            "clippy",
            "--locked",
            "--all-targets",
            "--all-features",
            "--",
            "-D",
            "warnings",
        ]
    )
    run([*PYTHON, "ruff", "check", *PYTHON_SOURCES])
    run([*PYTHON, "ruff", "format", "--check", *PYTHON_SOURCES])
    run(["bun", "run", "format", "--check"])
    run(["bun", "run", "typecheck"])
    run(["bun", "run", "test"])
    run(["cargo", "test", "--locked"])
    run([*PYTEST, "sdk/python", "tests/autogen", "-ra"])

    if opencode:
        run(
            [
                "cargo",
                "test",
                "--locked",
                "--test",
                "callbacks",
                "--test",
                "harness",
                "--test",
                "session",
                "--test",
                "scripted_end_to_end",
                "--test",
                "workspace_proxy",
                "--test",
                "subagent",
                "--",
                "--ignored",
            ]
        )
        run(
            [
                "cargo",
                "test",
                "--locked",
                "--test",
                "end_to_end",
                "scripted_session",
                "--",
                "--ignored",
            ]
        )
        run(
            ["cargo", "build", "--locked", "--bin", "main", "--bin", "workspace-server"]
        )
        run(
            [
                *PYTEST,
                "sdk/python",
                "-m",
                "scripted",
                "--haas-binary",
                str(ROOT / "target/debug/main"),
                "-ra",
            ]
        )
    if args.qemu:
        run(
            [
                "cargo",
                "test",
                "--locked",
                "--test",
                "qemu",
                "--test",
                "workspace",
                "--",
                "--ignored",
            ]
        )
        run(
            [
                "cargo",
                "test",
                "--locked",
                "--test",
                "end_to_end",
                "one_session_executes_tools_and_persists_events",
                "--",
                "--ignored",
                "--exact",
            ]
        )
    if args.docker:
        # QEMU-backed Python tests require both opt-ins. Docker alone stays scripted.
        run(
            [
                *PYTEST,
                "sdk/python",
                "-m",
                "containers",
                "--run-qemu" if args.qemu else "--run-containers",
                "-ra",
            ]
        )

    print("\nAll selected checks passed.")


if __name__ == "__main__":
    try:
        main()
    except subprocess.CalledProcessError as error:
        raise SystemExit(error.returncode) from None
