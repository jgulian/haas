#!/bin/sh
# Runs `cargo test <arguments>` with scripts/run-in-container.sh, in a container named
# haas-<worktree>-test unless HAAS_CONTAINER is set. The tests and guest images are built here first,
# since the container has no linker.
set -eu

here=$(dirname "$(readlink -f "$0")")
root=$(dirname "$here")
export HAAS_CONTAINER="${HAAS_CONTAINER:-haas-$(basename "$root")-test}"

cd "$root"
cargo test --no-run "$@"
# The tests build the guest images when they aren't current, which the container can't do either.
images/alpine/build.sh target/images/alpine

exec "$here/run-in-container.sh" \
    ${HAAS_TEST_POSTGRES_URL:+env HAAS_TEST_POSTGRES_URL="$HAAS_TEST_POSTGRES_URL"} \
    cargo test "$@"
