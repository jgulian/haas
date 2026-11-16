#!/bin/sh
# Builds the rustdoc for the workspace and serves it over HTTP.
#
# Usage:
#   scripts/doc.sh --all [--host HOST] [--port PORT]
#   scripts/doc.sh --crate CRATE [--host HOST] [--port PORT]
#
# --all          documents the public items of every workspace crate.
# --crate CRATE  documents one crate, including its private items.
# --host HOST    address to serve on (default 127.0.0.1).
# --port PORT    port to serve on (default 8080).
set -eu

usage() {
    sed -n '2,11s/^# \{0,1\}//p' "$0" >&2
    exit 2
}

here=$(dirname "$(readlink -f "$0")")
mode=
crate=
host=127.0.0.1
port=8080

while [ $# -gt 0 ]; do
    case $1 in
        --all) mode=all ;;
        --crate) [ $# -ge 2 ] || usage; mode=crate; crate=$2; shift ;;
        --host) [ $# -ge 2 ] || usage; host=$2; shift ;;
        --port) [ $# -ge 2 ] || usage; port=$2; shift ;;
        *) usage ;;
    esac
    shift
done

cd "$here/.."

case $mode in
    all)
        cargo doc --workspace --no-deps
        page=haas
        ;;
    crate)
        cargo doc --package "$crate" --no-deps --document-private-items
        page=$(echo "$crate" | tr - _)
        ;;
    *) usage ;;
esac

echo "Serving docs at http://$host:$port/$page/"
exec python3 -m http.server --directory "${CARGO_TARGET_DIR:-target}/doc" --bind "$host" "$port"
