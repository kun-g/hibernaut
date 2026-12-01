#!/usr/bin/env bash
# Installs the Dokploy credential proxy as a system service under its own user (hb-dokploy). Only that user can read
# the Dokploy API token. The account that runs hb gets a local client token and may only read; with --writer-user, a
# separate account gets a token of its own and is the only one whose changes go through.
# Run with sudo by the host's admin account, from a checkout that account controls (deploy/linux/README.md, 第 7 步).
# Re-running replaces the code and config, keeps the client and writer tokens, and keeps the Dokploy token unless
# --token-file gives a new one.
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
TOKEN="" HB_USER="" WRITER_USER="" BASE_URL=https://flashflock.com PORT=9200 PYTHON_BIN=/usr/bin/python3
SERVICE=1 DRY_RUN=0

usage() {
  cat <<'USAGE'
sudo deploy/dokploy-proxy/install.sh --hb-user USER [--token-file PATH] [options]

  --token-file PATH   a Dokploy API key on one line (mode 0400 or 0600); copied, delete the original afterwards.
                      Required the first time; left out, a re-run keeps the key the proxy already has
  --hb-user USER      the account that runs hb: may read listed endpoints, never change anything
  --writer-user USER  an account other than hb's whose changes (deploys, env) go through; left out, nothing changes
  --base-url URL      Dokploy (default https://flashflock.com); http only on loopback (the acceptance test's fake)
  --port N            loopback port (default 9200)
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
    --writer-user) WRITER_USER="${2:-}"; shift 2 ;;
    --base-url) BASE_URL="${2:-}"; shift 2 ;;
    --port) PORT="${2:-}"; shift 2 ;;
    --python) PYTHON_BIN="${2:-}"; shift 2 ;;
    --no-service) SERVICE=0; shift ;;
    --dry-run) DRY_RUN=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) usage >&2; die "unknown option: $1" ;;
  esac
done

[ "$(uname -s)" = Linux ] || die "Linux only"
[ -n "$HB_USER" ] || { usage >&2; die "--hb-user is required"; }
for reserved in "${RESERVED_USERS[@]}"; do
  [ "$HB_USER" != "$reserved" ] || die "--hb-user $HB_USER is reserved for another service on this host; use the account that runs hb"
  [ "$WRITER_USER" != "$reserved" ] || die "--writer-user $WRITER_USER is reserved for another service on this host"
done
[[ "$HB_USER" =~ ^[A-Za-z_][A-Za-z0-9_.-]*$ ]] && id -u "$HB_USER" >/dev/null 2>&1 || die "--hb-user $HB_USER is not a user here"
[ "$HB_USER" != "$SVC_USER" ] || die "--hb-user must be the account that runs hb"
if [ -n "$WRITER_USER" ]; then
  [[ "$WRITER_USER" =~ ^[A-Za-z_][A-Za-z0-9_.-]*$ ]] && id -u "$WRITER_USER" >/dev/null 2>&1 || die "--writer-user $WRITER_USER is not a user here"
  # hb's tasks share hb's uid: a writer they could act as would let any of them change production.
  [ "$(id -u "$WRITER_USER")" != "$(id -u "$HB_USER")" ] || die "--writer-user must be an account other than hb's ($HB_USER)"
  [ "$WRITER_USER" != "$SVC_USER" ] || die "--writer-user must not be the proxy's own account"
fi
# The real token never crosses a network in clear: https, or plain http to this machine only.
[[ "$BASE_URL" =~ ^https://[A-Za-z0-9.-]+(:[0-9]{1,5})?/?$ || "$BASE_URL" =~ ^http://(127\.0\.0\.1|localhost)(:[0-9]{1,5})?/?$ ]] \
  || die "--base-url must be https://host[:port] (http only to 127.0.0.1), got $BASE_URL"
[[ "$PORT" =~ ^[0-9]{1,5}$ ]] && [ "$PORT" -ge 1 ] && [ "$PORT" -le 65535 ] || die "--port must be 1-65535"
[ "$DRY_RUN" = 1 ] || [ "$(id -u)" -eq 0 ] || die "run with sudo (creates a system user, /opt, /etc and a service)"
if [ -n "$TOKEN" ]; then
  [ -f "$TOKEN" ] || die "no token file at $TOKEN"
  # The token must already be private where it lies; one that others could read may have been copied (revoke it).
  mode="$(stat -c %a "$TOKEN")"
  [ "$mode" = 400 ] || [ "$mode" = 600 ] || die "$TOKEN has mode $mode; it must be 0400 or 0600 (if others could read it, create a new key)"
  [ "$(grep -c . "$TOKEN")" = 1 ] || die "$TOKEN must hold the key on one line"
elif [ -s "$ETC/token" ]; then
  echo "keeping the Dokploy token already in $ETC/token"
else
  die "--token-file is required the first time (no $ETC/token yet)"
fi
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
[ -z "$TOKEN" ] || run install -o "$SVC_USER" -g "$SVC_USER" -m 0400 "$TOKEN" "$ETC/token"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT
local_token() {  # NAME: keep $ETC/NAME if it exists, else make a new one; leaves a copy in $TMP/NAME
  if [ "$DRY_RUN" = 0 ] && [ -s "$ETC/$1" ]; then
    cp "$ETC/$1" "$TMP/$1"
    echo "keeping the existing $1"
  else
    (umask 077; od -An -tx1 -N32 /dev/urandom | tr -d ' \n' >"$TMP/$1")
    run install -o "$SVC_USER" -g "$SVC_USER" -m 0400 "$TMP/$1" "$ETC/$1"
  fi
}
local_token client.token
config="# Written by deploy/dokploy-proxy/install.sh; no secrets here.
BASE_URL=$BASE_URL
PORT=$PORT
ALLOWED_UID=$HB_UID
TOKEN_FILE=$ETC/token
CLIENT_TOKEN_FILE=$ETC/client.token"
if [ -n "$WRITER_USER" ]; then
  local_token writer.token
  config="$config
WRITER_UID=$(id -u "$WRITER_USER")
WRITER_TOKEN_FILE=$ETC/writer.token"
fi
if [ "$DRY_RUN" = 1 ]; then echo "+ write $ETC/proxy.env"; else
  printf '%s\n' "$config" > "$ETC/proxy.env.tmp"; chown "root:$SVC_USER" "$ETC/proxy.env.tmp"
  chmod 0640 "$ETC/proxy.env.tmp"; mv "$ETC/proxy.env.tmp" "$ETC/proxy.env"
fi

# Each account's copy of its token, written as that account into its own directory: root never writes into another
# user's home, where a planted link would redirect the write. From /: the admin's working directory (where sudo
# started) is closed to them.
cd /
give_token() {  # USER TOKEN_NAME PATH_UNDER_HOME
  local home; home="$(getent passwd "$1" | cut -d: -f6)"
  run runuser -u "$1" -- mkdir -p -m 0700 "$home/$(dirname "$3")"
  if [ "$DRY_RUN" = 1 ]; then echo "+ write $home/$3 as $1"; else
    runuser -u "$1" -- sh -c 'umask 277; rm -f "$1.tmp"; cat >"$1.tmp" && mv -f "$1.tmp" "$1"' sh "$home/$3" <"$TMP/$2"
  fi
}
HB_TOKEN="$(getent passwd "$HB_USER" | cut -d: -f6)/.config/hibernaut/dokploy-proxy.token"
give_token "$HB_USER" client.token .config/hibernaut/dokploy-proxy.token
[ -z "$WRITER_USER" ] || give_token "$WRITER_USER" writer.token .config/hibernaut-dokploy/writer.token

if [ "$DRY_RUN" = 0 ]; then
  runuser -u "$SVC_USER" -- "$LAUNCHER" --config "$ETC/proxy.env" --check
  # The point of the proxy: the hb user must not be able to read the real token, nor the writer's.
  for f in token writer.token; do
    if runuser -u "$HB_USER" -- test -r "$ETC/$f"; then die "$HB_USER can read $ETC/$f"; fi
  done
fi

if [ "$SERVICE" = 1 ]; then
  run install -o root -g root -m 0644 "$HERE/hibernaut-dokploy-proxy.service" "$UNIT"
  run systemctl daemon-reload
  run systemctl enable hibernaut-dokploy-proxy.service
  run systemctl restart hibernaut-dokploy-proxy.service
fi

mode_text="no account may change anything"
[ -z "$WRITER_USER" ] || mode_text="only $WRITER_USER may change, with ~$WRITER_USER/.config/hibernaut-dokploy/writer.token"
cat <<DONE
Dokploy proxy installed: token $ETC/token (only $SVC_USER can read it), on 127.0.0.1:$PORT.
$HB_USER (uid $HB_UID) reads listed endpoints and fields; $mode_text.
${TOKEN:+Delete the copy you installed from: shred -u $TOKEN}
Put this in $HB_USER's hibernaut.toml (deploy/linux/make_config.py writes it):
[ops_tools]
dokploy_proxy_url = "http://127.0.0.1:$PORT"
dokploy_proxy_token_file = "$HB_TOKEN"
DONE
