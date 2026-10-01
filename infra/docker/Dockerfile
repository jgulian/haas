# Build from the repository root:
# docker build -f infra/docker/Dockerfile -t haas .
ARG RUST_VERSION=1

FROM rust:${RUST_VERSION}-bookworm AS rust-build
WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY src/ src/
RUN cargo build --locked --release --bin main

FROM debian:bookworm-slim AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates git openssh-client qemu-system-x86 qemu-utils tar \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=rust-build /build/target/release/main /usr/local/bin/haas

ENV HAAS_HOST=0.0.0.0 HAAS_PORT=8787
EXPOSE 8787
# main currently handles SIGINT for graceful shutdown.
STOPSIGNAL SIGINT
ENTRYPOINT ["/usr/local/bin/haas"]
