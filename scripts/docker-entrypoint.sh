#!/bin/sh
# Starts haas, generating a self-signed tunnel certificate first when the
# configured certificate and key paths are both absent.
set -eu

if [ -n "${HAAS_TUNNEL_CERTIFICATE:-}" ] && [ -n "${HAAS_TUNNEL_KEY:-}" ] \
    && [ ! -e "$HAAS_TUNNEL_CERTIFICATE" ] && [ ! -e "$HAAS_TUNNEL_KEY" ]; then
    mkdir -p "$(dirname "$HAAS_TUNNEL_CERTIFICATE")" "$(dirname "$HAAS_TUNNEL_KEY")"
    key_part="${HAAS_TUNNEL_KEY}.part"
    cert_part="${HAAS_TUNNEL_CERTIFICATE}.part"
    openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -noenc \
        -days 36500 \
        -subj /CN=haas \
        -addext subjectAltName=DNS:haas \
        -addext basicConstraints=critical,CA:FALSE \
        -keyout "$key_part" \
        -out "$cert_part"
    mv "$key_part" "$HAAS_TUNNEL_KEY"
    mv "$cert_part" "$HAAS_TUNNEL_CERTIFICATE"
fi

exec haas "$@"
