#!/bin/sh
# Builds the reference Alpine image in our format into the directory given, for QEMU and
# Firecracker alike: Firecracker's pinned kernel as vmlinux, and the root of Alpine's pinned cloud
# image, kept as cloud.qcow2, as the ext4 rootfs.ext4, with the inittab and stop_processes.py
# beside this script, msgpack for the guest's Python and haas's guest programs in /usr/local/bin.
# It also writes guest-files.tar, the inittab, stop_processes.py and guest programs with the
# directories a kernel mounts on, for a worker to put on top of a root made from an OCI image.
# The guest programs are built beside the directory, in guest-programs/. What's already built and
# current is kept, and builds running at once take turns.
set -eu

url=https://dl-cdn.alpinelinux.org/alpine/v3.24/releases/cloud/generic_alpine-3.24.1-x86_64-bios-cloudinit-r0.qcow2
sha256=6e2e6fe0572b6632527f268d3659e8fccebda4e1ee470fafe2c4d7b85b6a4df6
kernel_url=https://s3.amazonaws.com/spec.ccfc.min/firecracker-ci/20261028-84df49062576-0/x86_64/vmlinux-6.1.188
kernel_sha256=50048e55ab43115ef4798830cc8a8cde675f1d4d925b2450dcdb96ca5f77e0c1
msgpack_url=https://files.pythonhosted.org/packages/source/m/msgpack/msgpack-1.1.2.tar.gz
msgpack_sha256=3b60763c1373dd60f398488069bcdc703cd08a711477b5d480eecc9f9626f47e
# Where the image's Python looks for packages.
site_packages=/usr/lib/python3.14/site-packages
here=$(dirname "$(readlink -f "$0")")
image=$1
programs=$(dirname "$image")/guest-programs

"$here/../guest-programs/build.sh" "$programs"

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

if [ "$(cat "$image/vmlinux.sha256" 2>/dev/null)" != "$kernel_sha256" ]; then
    curl -sSfL -o "$image/vmlinux.part" "$kernel_url"
    echo "$kernel_sha256  $image/vmlinux.part" | sha256sum --check --quiet
    mv "$image/vmlinux.part" "$image/vmlinux"
    echo "$kernel_sha256" > "$image/vmlinux.sha256"
fi

install() {
    printf 'write %s %s\nsif %s uid 0\nsif %s gid 0\nsif %s mode %s\n' "$1" "$2" "$2" "$2" "$2" "$3"
}

# msgpack's Python files, which work without its compiled part, and msgpack.debugfs, the debugfs
# commands that put them in an image.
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

if [ "$image/cloud.qcow2" -nt "$image/rootfs.ext4" ] || [ "$here/inittab" -nt "$image/rootfs.ext4" ] \
    || [ "$here/stop_processes.py" -nt "$image/rootfs.ext4" ] \
    || [ "$image/msgpack.debugfs" -nt "$image/rootfs.ext4" ] \
    || [ "$programs/bin" -nt "$image/rootfs.ext4" ] || [ "$0" -nt "$image/rootfs.ext4" ]; then
    rm -f "$image/rootfs.ext4.part"
    qemu-img convert -O raw "$image/cloud.qcow2" "$image/rootfs.ext4.part"
    e2fsck -fy "$image/rootfs.ext4.part" >/dev/null 2>&1
    resize2fs "$image/rootfs.ext4.part" 512M >/dev/null 2>&1
    {
        echo "rm /etc/inittab"
        install "$here/inittab" /etc/inittab 0100644
        install "$here/stop_processes.py" /usr/local/bin/stop_processes.py 0100644
        cat "$image/msgpack.debugfs"
        for program in "$programs"/bin/*; do
            install "$program" "/usr/local/bin/${program##*/}" 0100755
        done
    } | debugfs -w -f - "$image/rootfs.ext4.part" >/dev/null 2>&1
    debugfs -R "cat /etc/inittab" "$image/rootfs.ext4.part" 2>/dev/null | cmp -s - "$here/inittab"
    debugfs -R "cat /usr/local/bin/stop_processes.py" "$image/rootfs.ext4.part" 2>/dev/null \
        | cmp -s - "$here/stop_processes.py"
    debugfs -R "cat $site_packages/msgpack/fallback.py" "$image/rootfs.ext4.part" 2>/dev/null \
        | cmp -s - "$image/msgpack/fallback.py"
    for program in "$programs"/bin/*; do
        debugfs -R "cat /usr/local/bin/${program##*/}" "$image/rootfs.ext4.part" 2>/dev/null \
            | cmp -s - "$program"
    done
    mv "$image/rootfs.ext4.part" "$image/rootfs.ext4"
fi

if [ "$here/inittab" -nt "$image/guest-files.tar" ] \
    || [ "$here/stop_processes.py" -nt "$image/guest-files.tar" ] \
    || [ "$programs/bin" -nt "$image/guest-files.tar" ] || [ "$0" -nt "$image/guest-files.tar" ]; then
    files=$image/guest-files
    rm -rf "$files"
    mkdir -p "$files/dev" "$files/proc" "$files/sys" "$files/tmp" "$files/etc" "$files/usr/local/bin"
    cp "$here/inittab" "$files/etc/"
    cp "$here/stop_processes.py" "$programs"/bin/* "$files/usr/local/bin/"
    chmod 0755 "$files/dev" "$files/proc" "$files/sys" "$files"/usr/local/bin/*
    chmod 0644 "$files/etc/inittab" "$files/usr/local/bin/stop_processes.py"
    chmod 1777 "$files/tmp"
    # Only these directories and the files: the directories the files are in stay the root's own.
    (cd "$files" && printf '%s\n' dev proc sys tmp && find etc usr -type f) \
        | tar -cf "$image/guest-files.tar.part" -C "$files" --owner=0 --group=0 --numeric-owner \
            --no-recursion -T -
    rm -r "$files"
    mv "$image/guest-files.tar.part" "$image/guest-files.tar"
fi
