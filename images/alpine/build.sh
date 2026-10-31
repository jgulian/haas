#!/bin/sh
# Builds the reference Alpine image in our format into the directory given: Alpine's pinned cloud
# image as base.qcow2, the cloud-init seed from the user-data beside this script as seed.img, and
# metadata.json. What's already built and current is kept, and builds running at once take turns.
set -eu

url=https://dl-cdn.alpinelinux.org/alpine/v3.24/releases/cloud/generic_alpine-3.24.1-x86_64-bios-cloudinit-r0.qcow2
sha256=6e2e6fe0572b6632527f268d3659e8fccebda4e1ee470fafe2c4d7b85b6a4df6
here=$(dirname "$(readlink -f "$0")")
image=$1

mkdir -p "$image"
exec 9>"$image/.lock"
flock 9
# Temporary files stay beside the image, not in /tmp.
export TMPDIR="$image"

if [ "$(cat "$image/base.sha256" 2>/dev/null)" != "$sha256" ]; then
    curl -sSfL -o "$image/base.qcow2.part" "$url"
    echo "$sha256  $image/base.qcow2.part" | sha256sum --check --quiet
    mv "$image/base.qcow2.part" "$image/base.qcow2"
    echo "$sha256" > "$image/base.sha256"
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
