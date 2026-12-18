FROM rust:1.99 AS haas
WORKDIR /haas
COPY Cargo.toml Cargo.lock ./
COPY crates crates
RUN cargo build --release --locked --package haas

FROM rust:1.99 AS images
RUN apt-get update \
    && apt-get install --yes --no-install-recommends ca-certificates curl e2fsprogs qemu-utils util-linux \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /haas
COPY Cargo.toml Cargo.lock ./
COPY crates crates
COPY images images
RUN images/alpine/build.sh /images/alpine \
    && rm -r /images/alpine/cloud.qcow2 /images/guest-programs

FROM ubuntu:26.04
# mke2fs makes a root disk from an OCI image's tar through libarchive.
RUN apt-get update \
    && apt-get install --yes --no-install-recommends ca-certificates curl e2fsprogs libarchive13t64 \
        openssl qemu-system-x86 \
    && rm -rf /var/lib/apt/lists/*
RUN curl -sSfL https://github.com/firecracker-microvm/firecracker/releases/download/v1.17.0/firecracker-v1.17.0-x86_64.tgz \
        | tar -xzOf - release-v1.17.0-x86_64/firecracker-v1.17.0-x86_64 > /usr/local/bin/firecracker \
    && echo "99ad0f5cd0514a88aad0e9ae8cfdb3cc3b4ab9d190e1194602406c786b5de7a5  /usr/local/bin/firecracker" | sha256sum --check --quiet \
    && chmod +x /usr/local/bin/firecracker
COPY --from=images /images /var/lib/haas/images
COPY --from=haas /haas/target/release/haas /usr/local/bin/haas
COPY scripts/docker-entrypoint.sh /usr/local/bin/docker-entrypoint.sh
ENTRYPOINT ["docker-entrypoint.sh"]
