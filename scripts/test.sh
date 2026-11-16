#!/bin/sh
# Runs all of the workspace's Rust tests, even after some fail. Tests that
# boot a VM are ignored unless their backend is chosen.
#
# Usage:
#   scripts/test.sh [--firecracker] [--qemu] [--all]
#
# --firecracker  also runs the tests that need Firecracker.
# --qemu         also runs the tests that need QEMU.
# --all          also runs the tests that need either.
set -eu

usage() {
    sed -n '2,10s/^# \{0,1\}//p' "$0" >&2
    exit 2
}

here=$(dirname "$(readlink -f "$0")")
features=

while [ $# -gt 0 ]; do
    case $1 in
        --firecracker) features=$features,firecracker ;;
        --qemu) features=$features,qemu ;;
        --all) features=$features,firecracker,qemu ;;
        *) usage ;;
    esac
    shift
done

cd "$here/.."
exec cargo test --workspace --no-fail-fast ${features:+--features "${features#,}"}
