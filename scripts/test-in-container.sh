#!/bin/sh
# Runs `cargo test <arguments>` in a container that may make a network namespace for each VM
# (domain::network). The tests and guest images are built here first, since the container's image
# has no linker. The container is named after the worktree, haas-<worktree>-test, or
# HAAS_TEST_CONTAINER, and joins the Docker network HAAS_TEST_DOCKER_NETWORK if that's set.
set -eu

here=$(dirname "$(readlink -f "$0")")
root=$(dirname "$here")
name=${HAAS_TEST_CONTAINER:-haas-$(basename "$root")-test}
capabilities=+net_admin,+net_raw,+sys_admin

cd "$root"
cargo test --no-run "$@"
# The tests build the guest images when they aren't current, which the image can't do either.
images/alpine/build.sh target/images/alpine
docker build --quiet --tag haas-test-runtime - < "$here/test-in-container.Dockerfile" >/dev/null

exec docker run --rm --init --name "$name" \
    --cap-drop=ALL --cap-add=NET_ADMIN --cap-add=NET_RAW --cap-add=SYS_ADMIN \
    --cap-add=SETUID --cap-add=SETGID --cap-add=SETPCAP \
    --security-opt seccomp=unconfined \
    --device=/dev/kvm --device=/dev/net/tun --device=/dev/vhost-vsock \
    --volume "$root:$root" --volume "$HOME/.cargo:$HOME/.cargo" --volume "$HOME/.rustup:$HOME/.rustup" \
    --env HOME="$HOME" --env PATH="$HOME/.cargo/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin" \
    ${HAAS_TEST_POSTGRES_URL:+--env HAAS_TEST_POSTGRES_URL="$HAAS_TEST_POSTGRES_URL"} \
    ${HAAS_TEST_DOCKER_NETWORK:+--network "$HAAS_TEST_DOCKER_NETWORK"} \
    --workdir "$root" --entrypoint setpriv haas-test-runtime \
    --reuid "$(id -u)" --regid "$(id -g)" --groups "$(stat -c %g /dev/kvm)" \
    --inh-caps "$capabilities" --ambient-caps "$capabilities" -- \
    cargo test "$@"
