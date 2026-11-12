#!/bin/sh
# Builds the reference Alpine image in our format into the directory given: Alpine's pinned cloud
# image, kept as cloud.qcow2, with Codex's exec server at /usr/local/bin/codex-exec-server, the
# inittab beside this script, msgpack for the guest's Python and cloud-init disabled, as the raw
# ext4 base.raw, and metadata.json.
# What's already built and current is kept, and builds running at once take turns.
set -eu

url=https://dl-cdn.alpinelinux.org/alpine/v3.24/releases/cloud/generic_alpine-3.24.1-x86_64-bios-cloudinit-r0.qcow2
sha256=6e2e6fe0572b6632527f268d3659e8fccebda4e1ee470fafe2c4d7b85b6a4df6
codex_url=https://github.com/openai/codex/releases/download/rust-v0.166.0/codex-exec-server-x86_64-unknown-linux-musl.tar.gz
codex_sha256=16f698d576fcd1d94e5e38b5c6ce48168afad1d95737b1eb2d84b3f0219ea6e3
msgpack_url=https://files.pythonhosted.org/packages/source/m/msgpack/msgpack-1.1.2.tar.gz
msgpack_sha256=3b60763c1373dd60f398488069bcdc703cd08a711477b5d480eecc9f9626f47e
# Where the image's Python looks for packages.
site_packages=/usr/lib/python3.14/site-packages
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

# msgpack's Python files, which work without its compiled part, and msgpack.debugfs, the debugfs
# commands that put them in an image. The Firecracker image's build uses both too.
if [ "$(cat "$image/msgpack.sha256" 2>/dev/null)" != "$msgpack_sha256" ] \
    || [ "$0" -nt "$image/msgpack.debugfs" ]; then
    curl -sSfL -o "$image/msgpack.tar.gz" "$msgpack_url"
    echo "$msgpack_sha256  $image/msgpack.tar.gz" | sha256sum --check --quiet
    rm -rf "$image/msgpack"
    tar -xzf "$image/msgpack.tar.gz" -C "$image" --strip-components=1 --wildcards \
        'msgpack-*/msgpack/*.py'
    rm "$image/msgpack.tar.gz"
    {
        echo "mkdir $site_packages/msgpack"
        for file in "$image"/msgpack/*.py; do
            install "$file" "$site_packages/msgpack/$(basename "$file")" 0100644
        done
    } > "$image/msgpack.debugfs"
    echo "$msgpack_sha256" > "$image/msgpack.sha256"
fi

if [ "$image/cloud.qcow2" -nt "$image/base.raw" ] || [ "$here/inittab" -nt "$image/base.raw" ] \
    || [ "$image/codex-exec-server" -nt "$image/base.raw" ] \
    || [ "$image/msgpack.debugfs" -nt "$image/base.raw" ] || [ "$0" -nt "$image/base.raw" ]; then
    rm -f "$image/base.raw.part"
    qemu-img convert -O raw "$image/cloud.qcow2" "$image/base.raw.part"
    e2fsck -fy "$image/base.raw.part" >/dev/null 2>&1
    resize2fs "$image/base.raw.part" 512M >/dev/null 2>&1
    {
        echo "rm /etc/inittab"
        install "$here/inittab" /etc/inittab 0100644
        install "$image/codex-exec-server" /usr/local/bin/codex-exec-server 0100755
        install /dev/null /etc/cloud/cloud-init.disabled 0100644
        cat "$image/msgpack.debugfs"
    } | debugfs -w -f - "$image/base.raw.part" >/dev/null 2>&1
    debugfs -R "cat /etc/inittab" "$image/base.raw.part" 2>/dev/null | cmp -s - "$here/inittab"
    debugfs -R "cat /usr/local/bin/codex-exec-server" "$image/base.raw.part" 2>/dev/null \
        | cmp -s - "$image/codex-exec-server"
    debugfs -R "ls /etc/cloud" "$image/base.raw.part" 2>/dev/null | grep -q cloud-init.disabled
    debugfs -R "cat $site_packages/msgpack/fallback.py" "$image/base.raw.part" 2>/dev/null \
        | cmp -s - "$image/msgpack/fallback.py"
    mv "$image/base.raw.part" "$image/base.raw"
fi

if [ "$0" -nt "$image/metadata.json" ]; then
    printf '{"platform": "alpine", "root": "doas", "uid": 1001, "gid": 1001}\n' \
        > "$image/metadata.json.part"
    mv "$image/metadata.json.part" "$image/metadata.json"
fi
