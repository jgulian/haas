# Build from the repository root:
# docker build -f infra/docker/Dockerfile -t haas .
ARG RUST_VERSION=1
ARG BUN_VERSION=1.4.2

FROM rust:${RUST_VERSION}-bookworm AS rust-build
WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY src/ src/
RUN cargo build --locked --release --bin main

FROM oven/bun:${BUN_VERSION} AS bun

FROM debian:bookworm-slim AS opencode-build
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates git python3 unzip \
    && rm -rf /var/lib/apt/lists/*
COPY --from=bun /usr/local/bin/bun /usr/local/bin/bun
WORKDIR /build
COPY package.json bun.lock tsconfig.json ./
COPY third_party/opencode/ third_party/opencode/
RUN bun run build && python3 third_party/opencode/build.py

FROM debian:bookworm-slim AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates git openssh-client qemu-system-x86 qemu-utils tar \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=rust-build /build/target/release/main /usr/local/bin/haas
COPY --from=opencode-build /build/.haas/bin/opencode .haas/bin/opencode
COPY --from=opencode-build /build/.haas/build/plugin.js .haas/build/plugin.js

ENV HAAS_HOST=0.0.0.0 HAAS_PORT=8787
EXPOSE 8787
# main currently handles SIGINT for graceful shutdown.
STOPSIGNAL SIGINT
ENTRYPOINT ["/usr/local/bin/haas"]
