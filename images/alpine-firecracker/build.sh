#!/bin/sh
set -eu

kernel_url=https://s3.amazonaws.com/spec.ccfc.min/firecracker-ci/20261028-84df49062576-0/x86_64/vmlinux-6.1.188
kernel_sha256=50048e55ab43115ef4798830cc8a8cde675f1d4d925b2450dcdb96ca5f77e0c1
here=$(dirname "$(readlink -f "$0")")
image=$1
alpine_qemu=$(dirname "$image")/alpine-qemu
# Built by the QEMU image's build.
programs=$(dirname "$image")/guest-programs

"$here/../alpine-qemu/build.sh" "$alpine_qemu"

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

install() {
    printf 'write %s %s\nsif %s uid 0\nsif %s gid 0\nsif %s mode %s\n' "$1" "$2" "$2" "$2" "$2" "$3"
}

if [ "$alpine_qemu/cloud.qcow2" -nt "$image/rootfs.ext4" ] || [ "$here/inittab" -nt "$image/rootfs.ext4" ] \
    || [ "$here/stop_processes.py" -nt "$image/rootfs.ext4" ] \
    || [ "$alpine_qemu/msgpack.debugfs" -nt "$image/rootfs.ext4" ] \
    || [ "$programs/bin" -nt "$image/rootfs.ext4" ] || [ "$0" -nt "$image/rootfs.ext4" ]; then
    rm -f "$image/rootfs.ext4.part"
    qemu-img convert -O raw "$alpine_qemu/cloud.qcow2" "$image/rootfs.ext4.part"
    e2fsck -fy "$image/rootfs.ext4.part" >/dev/null 2>&1
    resize2fs "$image/rootfs.ext4.part" 512M >/dev/null 2>&1
    {
        echo "rm /etc/inittab"
        install "$here/inittab" /etc/inittab 0100644
        install "$here/stop_processes.py" /usr/local/bin/stop_processes.py 0100644
        cat "$alpine_qemu/msgpack.debugfs"
        for program in "$programs"/bin/*; do
            install "$program" "/usr/local/bin/${program##*/}" 0100755
        done
    } | debugfs -w -f - "$image/rootfs.ext4.part" >/dev/null 2>&1
    debugfs -R "cat /etc/inittab" "$image/rootfs.ext4.part" 2>/dev/null | cmp -s - "$here/inittab"
    debugfs -R "cat /usr/local/bin/stop_processes.py" "$image/rootfs.ext4.part" 2>/dev/null \
        | cmp -s - "$here/stop_processes.py"
    msgpack=$(sed -n 's|^mkdir ||p' "$alpine_qemu/msgpack.debugfs")
    debugfs -R "cat $msgpack/fallback.py" "$image/rootfs.ext4.part" 2>/dev/null \
        | cmp -s - "$alpine_qemu/msgpack/fallback.py"
    for program in "$programs"/bin/*; do
        debugfs -R "cat /usr/local/bin/${program##*/}" "$image/rootfs.ext4.part" 2>/dev/null \
            | cmp -s - "$program"
    done
    mv "$image/rootfs.ext4.part" "$image/rootfs.ext4"
fi
