# The harness microVM's root filesystem: both harnesses, unmodified, and the haas init and agent.
# build.py fetches and verifies every input into the build context; this only assembles them.
FROM ghcr.io/astral-sh/uv:0.12.23 AS uv

FROM ubuntu@sha256:68ee22004a9109b44973313b02ff7b1de250f1de0f5ecb628d73f579aaff33ac AS rootfs
RUN apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
        bash ca-certificates curl git iproute2 python3 util-linux \
    && rm -rf /var/lib/apt/lists/*
COPY --from=uv /uv /usr/local/bin/uv
COPY codex /usr/local/bin/codex
COPY hermes /opt/hermes
# Hermes's lockfile needs Python 3.14, which Ubuntu 24.04 doesn't ship; uv installs a pinned build.
ENV UV_PYTHON_INSTALL_DIR=/opt/python
RUN uv python install 3.14.8 \
    && cd /opt/hermes \
    && UV_PYTHON_DOWNLOADS=never uv sync --frozen --no-dev --python 3.14.8 \
    && ln -s /opt/hermes/.venv/bin/hermes /usr/local/bin/hermes \
    && rm -rf /root/.cache
COPY init agent.py /haas/
RUN chmod 0755 /haas/init /usr/local/bin/codex

# Packs the filesystem above into an ext4 image, shrunk to fit: the guest mounts it read-only.
FROM ubuntu@sha256:68ee22004a9109b44973313b02ff7b1de250f1de0f5ecb628d73f579aaff33ac AS pack
RUN apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends e2fsprogs \
    && rm -rf /var/lib/apt/lists/*
COPY --from=rootfs / /rootfs
RUN mkfs.ext4 -q -L harness -d /rootfs /rootfs.ext4 8G \
    && e2fsck -fy /rootfs.ext4 \
    && resize2fs -M /rootfs.ext4
