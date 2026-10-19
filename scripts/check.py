#!/usr/bin/env python3
"""Run formatting, type checks, and fast tests; opt into external runtimes explicitly. Every
run needs HAAS_TEST_POSTGRES_URL, the Postgres server the tests make their databases on."""

import argparse
import fcntl
import json
import os
import shlex
import shutil
import subprocess
import sys
from contextlib import contextmanager
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tests/support"))

from sim import scratch

# The opt-in tiers, each its own flag, which --merge runs together.
TIERS = ["firecracker", "qemu", "sim"]
PYTHON = ["uv", "run", "--frozen", "--all-packages", "--all-extras"]
# Only a failed test keeps its tmp_path, for inspection.
PYTEST = [
    *PYTHON,
    "pytest",
    "-c",
    "sdk/python/pyproject.toml",
    "-o",
    "tmp_path_retention_policy=failed",
]
PYTHON_SOURCES = [
    "sdk/python",
    "tests/support/sim",
    "tests/sim",
    "scripts",
    "src/harness/image/build.py",
    "src/harness/image/agent.py",
    "src/workspace/claim/guest_tools/runner.py",
    "src/workspace/capabilities/codex_exec_server.py",
    "src/workspace/qemu/image/agent.py",
    "src/workspace/channel/channel.py",
]


def image_root() -> Path:
    """Where the QEMU and simulation tests keep guest images: HAAS_QEMU_IMAGE_ROOT, or without
    it the directory tests/support/images.json places them in."""
    images = json.loads((ROOT / "tests/support/images.json").read_text())
    return Path(
        os.environ.get("HAAS_QEMU_IMAGE_ROOT") or ROOT / images["directory"]
    ).resolve()


def images() -> list[str]:
    """The built-in images, as the API's pinned description names them."""
    openapi = json.loads((ROOT / "tests/fixtures/openapi.json").read_text())
    return openapi["components"]["schemas"]["Base"]["enum"]


@contextmanager
def machine_lock():
    """Holds the machine-wide lock the VM tiers of every checkout's checks take, so concurrent
    checks from different worktrees boot their VMs one at a time instead of overloading the
    machine. It lives in the user's cache, not a temporary directory, so every checkout finds
    the same one."""
    path = Path.home() / ".cache/haas/check.lock"
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print(f"\nWaiting for another check's VM tiers ({path})", flush=True)
            fcntl.flock(lock, fcntl.LOCK_EX)
        yield


def run(command, image=None):
    """Runs `command`, with HAAS_QEMU_IMAGE naming `image` when one is given; without one,
    the tests boot their own default image."""
    env = None if image is None else {**os.environ, "HAAS_QEMU_IMAGE": image}
    prefix = "" if image is None else f"HAAS_QEMU_IMAGE={image} "
    print(f"\n$ {prefix}{shlex.join(command)}", flush=True)
    subprocess.run(command, cwd=ROOT, check=True, env=env)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--merge",
        action="store_true",
        help=f"Run every opt-in tier: {', '.join(f'--{tier}' for tier in TIERS)}",
    )
    parser.add_argument(
        "--firecracker",
        action="store_true",
        help=(
            "Also build the harness microVM image and run the tests against real Firecracker "
            "and Codex; requires KVM and docker"
        ),
    )
    parser.add_argument(
        "--qemu",
        action="store_true",
        help=(
            "Also run real QEMU integrations once per selected image, built first into "
            f"{image_root()}; HAAS_QEMU_IMAGE_ROOT overrides where"
        ),
    )
    parser.add_argument(
        "--sim",
        action="store_true",
        help=(
            "Also run the simulation tests, which run HaaS as real processes with real VMs; "
            "requires what --qemu requires"
        ),
    )
    parser.add_argument(
        "--image",
        action="append",
        dest="images",
        choices=images(),
        help=(
            "Boot this built-in image in the QEMU and simulation tests, which run once per "
            "image; repeat it to select several. Without it, they boot their default image"
        ),
    )
    args = parser.parse_args()
    if args.merge:
        for tier in TIERS:
            setattr(args, tier, True)

    for executable in ["cargo", "cargo-modules", "uv"]:
        if shutil.which(executable) is None:
            parser.error(f"{executable} must be installed and on PATH")
    if not os.environ.get("HAAS_TEST_POSTGRES_URL"):
        parser.error(
            "Set HAAS_TEST_POSTGRES_URL to a Postgres server whose user can create databases"
        )
    if args.firecracker:
        if not os.access("/dev/kvm", os.R_OK | os.W_OK):
            parser.error("--firecracker needs read and write access to /dev/kvm")
        if shutil.which("docker") is None:
            parser.error("docker must be on PATH for --firecracker")
    if args.images and not (args.qemu or args.sim):
        parser.error("--image selects images for --qemu or --sim")
    if args.sim:
        args.qemu = True
    if args.qemu:
        os.environ["HAAS_QEMU_IMAGE_ROOT"] = str(image_root())
        for executable in [
            "qemu-system-x86_64",
            "qemu-img",
            "curl",
            "cloud-localds",
        ]:
            if shutil.which(executable) is None:
                parser.error(f"{executable} must be on PATH for --qemu")

    # Every temporary file the checks and the HaaS processes they start make lands there.
    scratch.use()

    run(["python3", "src/harness/image/build.py", "--check"])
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
    run([*PYTHON, "pyright", "sdk/python", "tests/support/sim", "tests/sim"])
    run(["cargo", "test", "--locked"])
    run([*PYTHON, "python", "scripts/sdk_types.py", "--check"])
    run(["python3", "scripts/docs.py", "build"])
    run([*PYTEST, "sdk/python", "-ra"])

    if args.firecracker:
        run(["python3", "src/harness/image/build.py"])
        run(
            [
                "cargo",
                "test",
                "--locked",
                "--lib",
                "real_",
                "--",
                "--ignored",
            ]
        )
    selected = args.images or [None]
    if args.qemu:
        with machine_lock():
            # Build each selected image now, so no test waits for one inside its timeout. An
            # image the root already has, built from its current recipe, is not built again. It
            # bakes with the accelerator the QEMU tests boot with.
            accelerator = (
                "kvm" if os.environ.get("HAAS_QEMU_ACCELERATOR") == "kvm" else "tcg"
            )
            for image in selected:
                run(
                    [
                        "cargo",
                        "run",
                        "--locked",
                        "--bin",
                        "qemu-image",
                        "--",
                        "--root",
                        os.environ["HAAS_QEMU_IMAGE_ROOT"],
                        "build",
                        *([] if image is None else [image]),
                        "--accelerator",
                        accelerator,
                    ]
                )
            for image in selected:
                run(
                    ["cargo", "test", "--locked", "--test", "qemu", "--", "--ignored"],
                    image,
                )
            if args.sim:
                for image in selected:
                    run([*PYTEST, "tests/sim", "-ra"], image)

    print("\nAll selected checks passed.")


if __name__ == "__main__":
    try:
        main()
    except subprocess.CalledProcessError as error:
        raise SystemExit(error.returncode) from None
