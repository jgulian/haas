#!/bin/sh
# Builds each image beside this script, from <name>/Dockerfile, and saves it in the folder given as
# <name>.tar, the OCI layout tar haas takes as an OCI image upload, for the chat app's --images.
set -eu

here=$(dirname "$(readlink -f "$0")")
images=$1

mkdir -p "$images"
for dockerfile in "$here"/*/Dockerfile; do
    name=$(basename "$(dirname "$dockerfile")")
    docker build --platform linux/amd64 --tag "haas-image-chat-$name" "$here/$name"
    docker save --platform linux/amd64 --output "$images/$name.tar" "haas-image-chat-$name"
done
