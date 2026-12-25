# The programs the tests that boot a VM run, for scripts/test-in-container.sh. It holds no haas
# binary and no guest images: the script mounts the worktree, which has the built tests and images.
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
