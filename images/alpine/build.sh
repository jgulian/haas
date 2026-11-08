#!/bin/sh
# Builds the reference Alpine image in our format into the directory given: Alpine's pinned cloud
# image, kept as cloud.qcow2, with Codex's exec server at /usr/local/bin/codex-exec-server as
# base.qcow2, the cloud-init seed from the user-data beside this script as seed.img, and
# metadata.json. What's already built and current is kept, and builds running at once take turns.
set -eu

url=https://dl-cdn.alpinelinux.org/alpine/v3.24/releases/cloud/generic_alpine-3.24.1-x86_64-bios-cloudinit-r0.qcow2
sha256=6e2e6fe0572b6632527f268d3659e8fccebda4e1ee470fafe2c4d7b85b6a4df6
codex_url=https://github.com/openai/codex/releases/download/rust-v0.166.0/codex-exec-server-x86_64-unknown-linux-musl.tar.gz
codex_sha256=16f698d576fcd1d94e5e38b5c6ce48168afad1d95737b1eb2d84b3f0219ea6e3
here=$(dirname "$(readlink -f "$0")")
image=$1

mkdir -p "$image"
exec 9>"$image/.lock"
flock 9
# Temporary files stay beside the image, not in /tmp.
export TMPDIR="$image"

if [ "$(cat "$image/cloud.sha256" 2>/dev/null)" != "$sha256" ]; then
    curl -sSfL -o "$image/cloud.qcow2.part" "$url"
    echo "$sha256  $image/cloud.qcow2.part" | sha256sum --check --quiet
    mv "$image/cloud.qcow2.part" "$image/cloud.qcow2"
    echo "$sha256" > "$image/cloud.sha256"
fi

if [ "$(cat "$image/codex-exec-server.sha256" 2>/dev/null)" != "$codex_sha256" ]; then
    curl -sSfL -o "$image/codex-exec-server.tar.gz" "$codex_url"
    echo "$codex_sha256  $image/codex-exec-server.tar.gz" | sha256sum --check --quiet
    tar -xzf "$image/codex-exec-server.tar.gz" -O codex-exec-server-x86_64-unknown-linux-musl \
        > "$image/codex-exec-server"
    rm "$image/codex-exec-server.tar.gz"
    echo "$codex_sha256" > "$image/codex-exec-server.sha256"
fi

install() {
    printf 'write %s %s\nsif %s uid 0\nsif %s gid 0\nsif %s mode %s\n' "$1" "$2" "$2" "$2" "$2" "$3"
}

if [ "$image/cloud.qcow2" -nt "$image/base.qcow2" ] \
    || [ "$image/codex-exec-server" -nt "$image/base.qcow2" ] || [ "$0" -nt "$image/base.qcow2" ]; then
    rm -f "$image/base.raw.part"
    qemu-img convert -O raw "$image/cloud.qcow2" "$image/base.raw.part"
    e2fsck -fy "$image/base.raw.part" >/dev/null 2>&1
    resize2fs "$image/base.raw.part" 512M >/dev/null 2>&1
    install "$image/codex-exec-server" /usr/local/bin/codex-exec-server 0100755 \
        | debugfs -w -f - "$image/base.raw.part" >/dev/null 2>&1
    debugfs -R "cat /usr/local/bin/codex-exec-server" "$image/base.raw.part" 2>/dev/null \
        | cmp -s - "$image/codex-exec-server"
    qemu-img convert -O qcow2 "$image/base.raw.part" "$image/base.qcow2.part"
    rm "$image/base.raw.part"
    mv "$image/base.qcow2.part" "$image/base.qcow2"
fi

if [ "$here/user-data" -nt "$image/seed.img" ] || [ "$0" -nt "$image/seed.img" ]; then
    printf 'instance-id: haas-alpine\n' > "$image/meta-data"
    cloud-localds "$image/seed.img.part" "$here/user-data" "$image/meta-data"
    rm "$image/meta-data"
    mv "$image/seed.img.part" "$image/seed.img"
fi

if [ "$0" -nt "$image/metadata.json" ]; then
    printf '{"platform": "alpine", "root": "doas", "uid": 1001, "gid": 1001}\n' \
        > "$image/metadata.json.part"
    mv "$image/metadata.json.part" "$image/metadata.json"
fi
