# Stage-1 acceptance image for deploy/linux (方案 B): Ubuntu 24.04 like codex-lab-sg-1, hb's own user, no logins.
# Build for arm64 (the host) and, optionally, linux/amd64; see deploy/linux/README.md.
FROM ubuntu:24.04
RUN apt-get update \
 && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
      git python3 python3-venv ca-certificates curl procps openssl \
 && rm -rf /var/lib/apt/lists/*
# gh from GitHub's own apt repository, as deploy/linux/README.md has the server do: Ubuntu's gh 2.45.0 lacks
# `gh pr checks --json`. The Ubuntu candidate is recorded for the acceptance log.
RUN apt-get update && apt-cache policy gh | sed -n 's/^ *Candidate: /ubuntu gh candidate: /p' > /etc/ubuntu-gh-candidate \
 && install -d -m 0755 /etc/apt/keyrings \
 && curl -fsSL https://cli.github.com/packages/githubcli-archive-keyring.gpg -o /etc/apt/keyrings/githubcli-archive-keyring.gpg \
 && chmod go+r /etc/apt/keyrings/githubcli-archive-keyring.gpg \
 && echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/githubcli-archive-keyring.gpg] https://cli.github.com/packages stable main" \
      > /etc/apt/sources.list.d/github-cli.list \
 && apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends gh \
 && rm -rf /var/lib/apt/lists/*
# ledger stands in for the other user on codex-lab-sg-1, whose home and git config hb must never touch.
RUN useradd -m -s /bin/bash hibernaut && useradd -m -s /bin/bash ledger && chmod 0700 /home/hibernaut /home/ledger
USER hibernaut
WORKDIR /home/hibernaut
RUN python3 -m venv /home/hibernaut/.venv-test \
 && /home/hibernaut/.venv-test/bin/pip install --quiet --disable-pip-version-check "pytest>=8.0" "pytest-xdist>=3.6"
