#!/bin/sh
set -eu

kernel_url=https://s3.amazonaws.com/spec.ccfc.min/firecracker-ci/20261028-84df49062576-0/x86_64/vmlinux-6.1.188
kernel_sha256=50048e55ab43115ef4798830cc8a8cde675f1d4d925b2450dcdb96ca5f77e0c1
codex_url=https://github.com/openai/codex/releases/download/rust-v0.166.0/codex-app-server-x86_64-unknown-linux-musl.tar.gz
codex_sha256=6f1053c7cdd5837fb1a7ee9b99d591302a5f9a23f0a0a9992948869230997ac4
here=$(dirname "$(readlink -f "$0")")
image=$1
alpine_ubuntu=$(dirname "$image")/alpine-ubuntu

"$here/../alpine-ubuntu/build.sh" "$alpine_ubuntu"

mkdir -p "$image"
exec 9>"$image/.lock"
flock 9
export TMPDIR="$image"

if [ "$(cat "$image/vmlinux.sha256" 2>/dev/null)" != "$kernel_sha256" ]; then
    curl -sSfL -o "$image/vmlinux.part" "$kernel_url"
    echo "$kernel_sha256  $image/vmlinux.part" | sha256sum --check --quiet
    mv "$image/vmlinux.part" "$image/vmlinux"
    echo "$kernel_sha256" > "$image/vmlinux.sha256"
fi

if [ "$(cat "$image/codex-app-server.sha256" 2>/dev/null)" != "$codex_sha256" ]; then
    curl -sSfL -o "$image/codex-app-server.tar.gz" "$codex_url"
    echo "$codex_sha256  $image/codex-app-server.tar.gz" | sha256sum --check --quiet
    tar -xzf "$image/codex-app-server.tar.gz" -O codex-app-server-x86_64-unknown-linux-musl \
        > "$image/codex-app-server"
    rm "$image/codex-app-server.tar.gz"
    echo "$codex_sha256" > "$image/codex-app-server.sha256"
fi

install() {
    printf 'write %s %s\nsif %s uid 0\nsif %s gid 0\nsif %s mode %s\n' "$1" "$2" "$2" "$2" "$2" "$3"
}

if [ "$alpine_ubuntu/cloud.qcow2" -nt "$image/rootfs.ext4" ] || [ "$here/inittab" -nt "$image/rootfs.ext4" ] \
    || [ "$here/stop_processes.py" -nt "$image/rootfs.ext4" ] \
    || [ "$alpine_ubuntu/msgpack.debugfs" -nt "$image/rootfs.ext4" ] \
    || [ "$image/codex-app-server" -nt "$image/rootfs.ext4" ] || [ "$0" -nt "$image/rootfs.ext4" ]; then
    rm -f "$image/rootfs.ext4.part"
    qemu-img convert -O raw "$alpine_ubuntu/cloud.qcow2" "$image/rootfs.ext4.part"
    e2fsck -fy "$image/rootfs.ext4.part" >/dev/null 2>&1
    resize2fs "$image/rootfs.ext4.part" 512M >/dev/null 2>&1
    {
        echo "rm /etc/inittab"
        install "$here/inittab" /etc/inittab 0100644
        install "$here/stop_processes.py" /usr/local/bin/stop_processes.py 0100644
        install "$image/codex-app-server" /usr/local/bin/codex-app-server 0100755
        cat "$alpine_ubuntu/msgpack.debugfs"
    } | debugfs -w -f - "$image/rootfs.ext4.part" >/dev/null 2>&1
    debugfs -R "cat /etc/inittab" "$image/rootfs.ext4.part" 2>/dev/null | cmp -s - "$here/inittab"
    debugfs -R "cat /usr/local/bin/stop_processes.py" "$image/rootfs.ext4.part" 2>/dev/null \
        | cmp -s - "$here/stop_processes.py"
    debugfs -R "cat /usr/local/bin/codex-app-server" "$image/rootfs.ext4.part" 2>/dev/null \
        | cmp -s - "$image/codex-app-server"
    msgpack=$(sed -n 's|^mkdir ||p' "$alpine_ubuntu/msgpack.debugfs")
    debugfs -R "cat $msgpack/fallback.py" "$image/rootfs.ext4.part" 2>/dev/null \
        | cmp -s - "$alpine_ubuntu/msgpack/fallback.py"
    mv "$image/rootfs.ext4.part" "$image/rootfs.ext4"
fi
