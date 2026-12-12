#!/bin/sh
# Builds haas's guest programs, the binaries of the crates in crates/guest/, for
# x86_64-unknown-linux-musl into bin/ in the directory given, for each image's build to put in the
# image. A program in bin/ is replaced only when it changed, so bin/ is newer than an image only
# when the image needs its programs again. Builds running at once take turns.
set -eu

target=x86_64-unknown-linux-musl
binaries="haas-guest-tools haas-harness-proxy"
here=$(dirname "$(readlink -f "$0")")
programs=$1

mkdir -p "$programs/bin"
exec 9>"$programs/.lock"
flock 9

rustup --quiet target add "$target"
# The build has a target directory of its own, so it doesn't wait on a cargo running the test that
# builds an image.
cargo build --quiet --release --locked --target "$target" --target-dir "$programs/target" \
    --manifest-path "$here/../../Cargo.toml" $(for binary in $binaries; do echo --bin "$binary"; done)
for binary in $binaries; do
    if ! cmp -s "$programs/target/$target/release/$binary" "$programs/bin/$binary"; then
        cp "$programs/target/$target/release/$binary" "$programs/$binary.part"
        mv "$programs/$binary.part" "$programs/bin/$binary"
    fi
done
