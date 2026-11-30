# Stage-1 acceptance image for deploy/linux (方案 B): Ubuntu 24.04 like codex-lab-sg-1, hb's own user, no logins.
# Build for arm64 (the host) and, optionally, linux/amd64; see README.md in this directory.
FROM ubuntu:24.04
RUN apt-get update \
 && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
      git python3 python3-venv ca-certificates curl procps openssl \
 && rm -rf /var/lib/apt/lists/*
RUN useradd -m -s /bin/bash hibernaut
USER hibernaut
WORKDIR /home/hibernaut
RUN python3 -m venv /home/hibernaut/.venv-test \
 && /home/hibernaut/.venv-test/bin/pip install --quiet --disable-pip-version-check "pytest>=8.0" "pytest-xdist>=3.6"
