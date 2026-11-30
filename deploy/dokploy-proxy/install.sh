#!/usr/bin/env bash
# Installs the Dokploy credential proxy as a system service under its own user (hb-dokploy). Only that user can read
# the Dokploy API token; the account that runs hb gets a local client token and calls http://127.0.0.1:PORT, and the
# proxy answers that account's uid only. Read-only until --allow-changes (the cutover).
# Run with sudo by the host's admin account, from a checkout that account controls (deploy/linux/README.md, 第 7 步).
# Re-running replaces the code, config and token with the ones given and keeps the client token.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CHECKOUT="$(cd "$HERE/../.." && pwd)"
SRC="$CHECKOUT/src/agent_runtime"
FILES=(__init__.py adapters/__init__.py adapters/credential_proxy/__init__.py adapters/credential_proxy/dokploy.py)
# Other services' accounts on codex-lab-sg-1: never the hb user.
RESERVED_USERS=(root ledger)
SVC_USER=hb-dokploy
PREFIX=/opt/hibernaut-dokploy-proxy
ETC=/etc/hibernaut-dokploy-proxy
LAUNCHER="$PREFIX/bin/hibernaut-dokploy-proxy"
UNIT=/etc/systemd/system/hibernaut-dokploy-proxy.service
TOKEN="" HB_USER="" BASE_URL=https://flashflock.com PORT=9200 ALLOW_CHANGES=0 PYTHON_BIN=/usr/bin/python3
SERVICE=1 DRY_RUN=0

usage() {
  cat <<'USAGE'
sudo deploy/dokploy-proxy/install.sh --token-file PATH --hb-user USER [options]

  --token-file PATH   a Dokploy API key on one line (mode 0400 or 0600); copied, delete the original afterwards
  --hb-user USER      the account that runs hb: the only user the proxy answers
  --base-url URL      Dokploy (default https://flashflock.com); http only on loopback (the acceptance test's fake)
  --port N            loopback port (default 9200)
  --allow-changes     forward POST calls too (deploys, env changes); without it the proxy is read-only
  --python PATH       Python 3.11+ outside home directories (default /usr/bin/python3)
  --no-service        install code, config and tokens but no systemd unit (containers)
  --dry-run           print the commands instead of running them
USAGE
}

die() { echo "install.sh: $*" >&2; exit 1; }
run() { if [ "$DRY_RUN" = 1 ]; then printf '+'; printf ' %q' "$@"; printf '\n'; else "$@"; fi; }

while [ $# -gt 0 ]; do
  case "$1" in
    --token-file) TOKEN="${2:-}"; shift 2 ;;
    --hb-user) HB_USER="${2:-}"; shift 2 ;;
    --base-url) BASE_URL="${2:-}"; shift 2 ;;
    --port) PORT="${2:-}"; shift 2 ;;
    --allow-changes) ALLOW_CHANGES=1; shift ;;
    --python) PYTHON_BIN="${2:-}"; shift 2 ;;
    --no-service) SERVICE=0; shift ;;
    --dry-run) DRY_RUN=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) usage >&2; die "unknown option: $1" ;;
  esac
done

[ "$(uname -s)" = Linux ] || die "Linux only"
[ -n "$TOKEN" ] && [ -n "$HB_USER" ] || { usage >&2; die "--token-file and --hb-user are required"; }
for reserved in "${RESERVED_USERS[@]}"; do
  [ "$HB_USER" != "$reserved" ] || die "--hb-user $HB_USER is reserved for another service on this host; use the account that runs hb"
done
[[ "$HB_USER" =~ ^[A-Za-z_][A-Za-z0-9_.-]*$ ]] && id -u "$HB_USER" >/dev/null 2>&1 || die "--hb-user $HB_USER is not a user here"
[ "$HB_USER" != "$SVC_USER" ] || die "--hb-user must be the account that runs hb"
# The real token never crosses a network in clear: https, or plain http to this machine only.
[[ "$BASE_URL" =~ ^https://[A-Za-z0-9.-]+(:[0-9]{1,5})?/?$ || "$BASE_URL" =~ ^http://(127\.0\.0\.1|localhost)(:[0-9]{1,5})?/?$ ]] \
  || die "--base-url must be https://host[:port] (http only to 127.0.0.1), got $BASE_URL"
[[ "$PORT" =~ ^[0-9]{1,5}$ ]] && [ "$PORT" -ge 1 ] && [ "$PORT" -le 65535 ] || die "--port must be 1-65535"
[ "$DRY_RUN" = 1 ] || [ "$(id -u)" -eq 0 ] || die "run with sudo (creates a system user, /opt, /etc and a service)"
[ -f "$TOKEN" ] || die "no token file at $TOKEN"
# The token must already be private where it lies; one that others could read may have been copied (revoke it).
mode="$(stat -c %a "$TOKEN")"
[ "$mode" = 400 ] || [ "$mode" = 600 ] || die "$TOKEN has mode $mode; it must be 0400 or 0600 (if others could read it, create a new key)"
[ "$(grep -c . "$TOKEN")" = 1 ] || die "$TOKEN must hold the key on one line"
case "$PYTHON_BIN" in /home/*|/root/*|/Users/*) die "--python must live outside home directories" ;; /*) ;; *) die "--python must be an absolute path" ;; esac
"$PYTHON_BIN" -c 'import sys; sys.exit(0 if sys.version_info >= (3, 11) else 1)' || die "$PYTHON_BIN is not Python 3.11+"
for f in "${FILES[@]}"; do
  [ -f "$SRC/$f" ] || die "run this from a Hibernaut checkout ($SRC/$f is missing)"
done
# The code copied into /opt runs as the proxy: it must come from a checkout the hb user cannot change (the admin's own
# clone), never from the hb user's checkout.
HB_UID="$(id -u "$HB_USER")"
while IFS= read -r path; do
  [ "$(stat -c %u "$path")" != "$HB_UID" ] || die "$path belongs to $HB_USER; run this from the admin's own checkout"
  case "$(stat -c %A "$path")" in ?????w????|????????w?) die "$path is writable by group or others; use a checkout only the admin can change" ;; esac
done < <(find "$HERE" "$SRC/__init__.py" "$SRC/adapters/__init__.py" "$SRC/adapters/credential_proxy" -maxdepth 1)
if ! id -u "$SVC_USER" >/dev/null 2>&1; then
  run useradd --system --user-group --no-create-home --home-dir /nonexistent --shell /usr/sbin/nologin "$SVC_USER"
fi

# Root-owned code: the hb user can change its own checkout, so the proxy never runs code from it.
run install -d -o root -g root -m 0755 "$PREFIX" "$PREFIX/bin" "$PREFIX/src" "$PREFIX/src/agent_runtime" \
  "$PREFIX/src/agent_runtime/adapters" "$PREFIX/src/agent_runtime/adapters/credential_proxy"
for f in "${FILES[@]}"; do
  run install -o root -g root -m 0644 "$SRC/$f" "$PREFIX/src/agent_runtime/$f"
done
if [ "$DRY_RUN" = 1 ]; then echo "+ write $LAUNCHER"; else
  printf '%s\n' "#!$PYTHON_BIN -I" "import sys" "sys.path.insert(0, \"$PREFIX/src\")" \
    "from agent_runtime.adapters.credential_proxy.dokploy import main" "raise SystemExit(main())" > "$LAUNCHER.tmp"
  chown root:root "$LAUNCHER.tmp"; chmod 0755 "$LAUNCHER.tmp"; mv "$LAUNCHER.tmp" "$LAUNCHER"
fi

run install -d -o root -g "$SVC_USER" -m 0750 "$ETC"
run install -o "$SVC_USER" -g "$SVC_USER" -m 0400 "$TOKEN" "$ETC/token"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT
if [ "$DRY_RUN" = 0 ] && [ -s "$ETC/client.token" ]; then
  cp "$ETC/client.token" "$TMP/client.token"
  echo "keeping the existing client token"
else
  (umask 077; od -An -tx1 -N32 /dev/urandom | tr -d ' \n' >"$TMP/client.token")
  run install -o "$SVC_USER" -g "$SVC_USER" -m 0400 "$TMP/client.token" "$ETC/client.token"
fi
config="# Written by deploy/dokploy-proxy/install.sh; no secrets here.
BASE_URL=$BASE_URL
PORT=$PORT
ALLOW_CHANGES=$ALLOW_CHANGES
ALLOWED_UID=$HB_UID
TOKEN_FILE=$ETC/token
CLIENT_TOKEN_FILE=$ETC/client.token"
if [ "$DRY_RUN" = 1 ]; then echo "+ write $ETC/proxy.env"; else
  printf '%s\n' "$config" > "$ETC/proxy.env.tmp"; chown "root:$SVC_USER" "$ETC/proxy.env.tmp"
  chmod 0640 "$ETC/proxy.env.tmp"; mv "$ETC/proxy.env.tmp" "$ETC/proxy.env"
fi

# The hb user's copy of the client token, written as that user into its own directory. From /: the admin's working
# directory (where sudo started) is closed to the hb user.
HB_HOME="$(getent passwd "$HB_USER" | cut -d: -f6)"
HB_TOKEN="$HB_HOME/.config/hibernaut/dokploy-proxy.token"
cd /
# Root never writes into the hb user's home: a link planted there would redirect the write.
run runuser -u "$HB_USER" -- mkdir -p -m 0700 "$HB_HOME/.config/hibernaut"
if [ "$DRY_RUN" = 1 ]; then echo "+ write $HB_TOKEN as $HB_USER"; else
  runuser -u "$HB_USER" -- sh -c 'umask 277; rm -f "$1.tmp"; cat >"$1.tmp" && mv -f "$1.tmp" "$1"' sh "$HB_TOKEN" \
    <"$TMP/client.token"
fi

if [ "$DRY_RUN" = 0 ]; then
  runuser -u "$SVC_USER" -- "$LAUNCHER" --config "$ETC/proxy.env" --check
  # The point of the proxy: the hb user must not be able to read the real token.
  if runuser -u "$HB_USER" -- test -r "$ETC/token"; then die "$HB_USER can read $ETC/token"; fi
fi

if [ "$SERVICE" = 1 ]; then
  run install -o root -g root -m 0644 "$HERE/hibernaut-dokploy-proxy.service" "$UNIT"
  run systemctl daemon-reload
  run systemctl enable hibernaut-dokploy-proxy.service
  run systemctl restart hibernaut-dokploy-proxy.service
fi

mode_text="read-only"; [ "$ALLOW_CHANGES" = 0 ] || mode_text="reads and changes"
cat <<DONE
Dokploy proxy installed ($mode_text): token $ETC/token (only $SVC_USER can read it), answers uid $HB_UID ($HB_USER) on 127.0.0.1:$PORT.
Delete the copy you installed from: shred -u $TOKEN
Put this in $HB_USER's hibernaut.toml (deploy/linux/make_config.py writes it):
[ops_tools]
dokploy_proxy_url = "http://127.0.0.1:$PORT"
dokploy_proxy_token_file = "$HB_TOKEN"
DONE
