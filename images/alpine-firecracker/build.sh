#!/bin/sh
set -eu

kernel_url=https://s3.amazonaws.com/spec.ccfc.min/firecracker-ci/20261028-84df49062576-0/x86_64/vmlinux-6.1.188
kernel_sha256=50048e55ab43115ef4798830cc8a8cde675f1d4d925b2450dcdb96ca5f77e0c1
here=$(dirname "$(readlink -f "$0")")
image=$1
alpine=$(dirname "$image")/alpine

"$here/../alpine/build.sh" "$alpine"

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

if [ "$alpine/base.qcow2" -nt "$image/rootfs.ext4" ] || [ "$here/inittab" -nt "$image/rootfs.ext4" ] \
    || [ "$0" -nt "$image/rootfs.ext4" ]; then
    rm -f "$image/rootfs.ext4.part"
    qemu-img convert -O raw "$alpine/base.qcow2" "$image/rootfs.ext4.part"
    debugfs -w -f - "$image/rootfs.ext4.part" >/dev/null 2>&1 <<EOF
rm /etc/inittab
write $here/inittab /etc/inittab
sif /etc/inittab uid 0
sif /etc/inittab gid 0
sif /etc/inittab mode 0100644
EOF
    debugfs -R "cat /etc/inittab" "$image/rootfs.ext4.part" 2>/dev/null | cmp -s - "$here/inittab"
    mv "$image/rootfs.ext4.part" "$image/rootfs.ext4"
fi
