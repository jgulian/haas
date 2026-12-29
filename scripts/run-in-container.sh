#!/bin/sh
# Runs a command of this worktree in a container that may make a network namespace for each VM
# (domain::network), as you. The worktree is mounted where it is, and the container's image has only
# what haas and its tests run, no compiler or linker, so build what the command needs first. The
# container is named after the worktree, haas-<worktree>-run, or HAAS_CONTAINER, and joins the Docker
# network HAAS_DOCKER_NETWORK if that's set.
#
# Usage:
#   scripts/run-in-container.sh <command> [<argument>...]
#
# With HAAS_DOCKER_NETWORK=host, haas is reached from this machine, and reaches a model or MCP server
# at its 127.0.0.1:
#   HAAS_DOCKER_NETWORK=host scripts/run-in-container.sh env HAAS_POSTGRES_URL=... \
#       target/debug/haas api-and-worker --api-address 127.0.0.1:8080 ...
set -eu

here=$(dirname "$(readlink -f "$0")")
root=$(dirname "$here")
name=${HAAS_CONTAINER:-haas-$(basename "$root")-run}
capabilities=+net_admin,+net_raw,+sys_admin

docker build --quiet --tag haas-runtime - < "$here/run-in-container.Dockerfile" >/dev/null

exec docker run --rm --init --name "$name" \
    --cap-drop=ALL --cap-add=NET_ADMIN --cap-add=NET_RAW --cap-add=SYS_ADMIN \
    --cap-add=SETUID --cap-add=SETGID --cap-add=SETPCAP --cap-add=KILL \
    --security-opt seccomp=unconfined \
    --device=/dev/kvm --device=/dev/net/tun \
    --volume "$root:$root" --volume "$HOME/.cargo:$HOME/.cargo" --volume "$HOME/.rustup:$HOME/.rustup" \
    --env HOME="$HOME" --env PATH="$HOME/.cargo/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin" \
    ${HAAS_DOCKER_NETWORK:+--network "$HAAS_DOCKER_NETWORK"} \
    --workdir "$root" --entrypoint setpriv haas-runtime \
    --reuid "$(id -u)" --regid "$(id -g)" --groups "$(stat -c %g /dev/kvm)" \
    --inh-caps "$capabilities" --ambient-caps "$capabilities" -- \
    "$@"
