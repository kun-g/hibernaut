# Build from the repository root:
#   docker build -f deploy/control-plane/Dockerfile -t hibernaut-control-plane .
#
# Single stdlib-only ARM64/AMD64 image serving all headless control-plane roles:
#   - hibernaut daemon:    python3 -m agent_runtime.app.main --config /etc/hibernaut/hibernaut.toml
#   - dashboard:           python3 -m dashboard --config /etc/hibernaut/hibernaut.toml --host 0.0.0.0 --port 8877
#   - github-app-broker:   /opt/hibernaut-github-app/bin/hibernaut-github-app-broker --config ...
#   - drive-proxy:         /opt/hibernaut-drive-proxy/bin/hibernaut-drive-proxy --config ...
#   - workspace-pull:      /usr/local/bin/workspace-pull
#   - switchboard:         python3 -m switchboard.app --config /etc/switchboard/switchboard.toml
#   - taskboard:           python3 -m taskboard.app --config /etc/taskboard/taskboard.toml
#   - connector-hub:       python3 -m connector_hub --config /etc/connector-hub/connector-hub.json
#
# Never bake instance configs, tokens, keys, or SQLite state into this image.
FROM python:3.13-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src

RUN apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
        ca-certificates curl git openssl \
    && install -d -m 0755 /etc/apt/keyrings \
    && curl -fsSL https://cli.github.com/packages/githubcli-archive-keyring.gpg \
        -o /etc/apt/keyrings/githubcli-archive-keyring.gpg \
    && chmod go+r /etc/apt/keyrings/githubcli-archive-keyring.gpg \
    && echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/githubcli-archive-keyring.gpg] https://cli.github.com/packages stable main" \
        > /etc/apt/sources.list.d/github-cli.list \
    && apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends gh \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY src /app/src
COPY schemas /app/schemas
COPY deploy/linux/bin/workspace-pull /usr/local/bin/workspace-pull

RUN chmod 0755 /usr/local/bin/workspace-pull \
    && install -d -m 0755 /opt/hibernaut-github-app/bin /opt/hibernaut-drive-proxy/bin \
    && printf '%s\n' \
        '#!/usr/local/bin/python3 -I' \
        'import sys' \
        'sys.path.insert(0, "/app/src")' \
        'from switchboard.github_app_broker import main' \
        'raise SystemExit(main())' \
        > /opt/hibernaut-github-app/bin/hibernaut-github-app-broker \
    && printf '%s\n' \
        '#!/usr/local/bin/python3 -I' \
        'import sys' \
        'sys.path.insert(0, "/app/src")' \
        'from agent_runtime.app.github_app_identity import main' \
        'raise SystemExit(main(["gh", *sys.argv[1:]]))' \
        > /opt/hibernaut-github-app/bin/gh \
    && printf '%s\n' \
        '#!/usr/local/bin/python3 -I' \
        'import sys' \
        'sys.path.insert(0, "/app/src")' \
        'from agent_runtime.app.github_app_identity import main' \
        'raise SystemExit(main(["git-credential", *sys.argv[1:]]))' \
        > /opt/hibernaut-github-app/bin/git-credential-hibernaut \
    && printf '%s\n' \
        '#!/usr/local/bin/python3 -I' \
        'import sys' \
        'sys.path.insert(0, "/app/src")' \
        'from agent_runtime.adapters.credential_proxy.gdrive_queue import main' \
        'raise SystemExit(main())' \
        > /opt/hibernaut-drive-proxy/bin/hibernaut-drive-proxy \
    && chmod 0755 \
        /opt/hibernaut-github-app/bin/hibernaut-github-app-broker \
        /opt/hibernaut-github-app/bin/gh \
        /opt/hibernaut-github-app/bin/git-credential-hibernaut \
        /opt/hibernaut-drive-proxy/bin/hibernaut-drive-proxy \
    && groupadd --gid 1000 hibernaut \
    && useradd --uid 1000 --gid 1000 --create-home --shell /bin/bash hibernaut \
    && groupadd --gid 1001 hb-github-app \
    && useradd --uid 1001 --gid 1001 --no-create-home --shell /usr/sbin/nologin hb-github-app \
    && groupadd --gid 1002 hb-drive-proxy \
    && useradd --uid 1002 --gid 1002 --no-create-home --shell /usr/sbin/nologin hb-drive-proxy \
    && mkdir -p /data /etc/hibernaut /run/hibernaut-github-app \
    && chown 1000:1000 /data /home/hibernaut \
    && chown 1001:1001 /run/hibernaut-github-app \
    && chmod 0755 /run/hibernaut-github-app

USER 1000:1000
WORKDIR /app

EXPOSE 8080 8790 8796 8877
STOPSIGNAL SIGTERM

ENTRYPOINT ["python3", "-m", "agent_runtime.app.main"]
