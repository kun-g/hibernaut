#!/usr/bin/env bash
# Installs the GitHub App token broker as a system service under its own user (hb-github-app). Only that user can read
# the App key; the account that runs hb asks the broker over a Unix socket and gets installation tokens, never the key.
# Run with sudo by the host's admin account (deploy/linux/README.md, 第 2 阶段). Re-running replaces the code, config
# and key with the ones given.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SRC="$(cd "$HERE/../.." && pwd)/src/switchboard"
SVC_USER=hb-github-app
PREFIX=/opt/hibernaut-github-app
ETC=/etc/hibernaut-github-app
LAUNCHER="$PREFIX/bin/hibernaut-github-app-broker"
UNIT=/etc/systemd/system/hibernaut-github-app.service
KEY="" APP_ID="" HB_USER="" OWNERS="kun-g,LambdaTheory,gy9037" PERMISSIONS="" API_URL="" PYTHON_BIN=/usr/bin/python3
SERVICE=1 DRY_RUN=0

usage() {
  cat <<'USAGE'
sudo deploy/linux/install-github-app-broker.sh --key PATH --app-id ID --hb-user USER [options]

  --key PATH          the App private key (PEM, mode 0400 or 0600); copied, delete the original afterwards
  --app-id ID         the App's numeric ID
  --hb-user USER      the account that runs hb: the only user the broker answers
  --owners LIST       repository owners the App answers for (default kun-g,LambdaTheory,gy9037)
  --permissions LIST  optional narrowing, e.g. contents:write,pull_requests:write,issues:write
  --python PATH       Python 3.11+ outside home directories (default /usr/bin/python3)
  --api-url URL       GitHub API base (default https://api.github.com; the acceptance container points it at a fake)
  --no-service        install code, config and key but no systemd unit (containers)
  --dry-run           print the commands instead of running them
USAGE
}

die() { echo "install-github-app-broker.sh: $*" >&2; exit 1; }
run() { if [ "$DRY_RUN" = 1 ]; then printf '+'; printf ' %q' "$@"; printf '\n'; else "$@"; fi; }

while [ $# -gt 0 ]; do
  case "$1" in
    --key) KEY="${2:-}"; shift 2 ;;
    --app-id) APP_ID="${2:-}"; shift 2 ;;
    --hb-user) HB_USER="${2:-}"; shift 2 ;;
    --owners) OWNERS="${2:-}"; shift 2 ;;
    --permissions) PERMISSIONS="${2:-}"; shift 2 ;;
    --python) PYTHON_BIN="${2:-}"; shift 2 ;;
    --api-url) API_URL="${2:-}"; shift 2 ;;
    --no-service) SERVICE=0; shift ;;
    --dry-run) DRY_RUN=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) usage >&2; die "unknown option: $1" ;;
  esac
done

[ "$(uname -s)" = Linux ] || die "Linux only"
[ -n "$KEY" ] && [ -n "$APP_ID" ] && [ -n "$HB_USER" ] || { usage >&2; die "--key, --app-id and --hb-user are required"; }
[[ "$APP_ID" =~ ^[0-9]+$ ]] || die "--app-id must be the App's numeric ID"
[[ "$HB_USER" =~ ^[A-Za-z_][A-Za-z0-9_.-]*$ ]] && id -u "$HB_USER" >/dev/null 2>&1 || die "--hb-user $HB_USER is not a user here"
[ "$HB_USER" != root ] && [ "$HB_USER" != "$SVC_USER" ] || die "--hb-user must be the account that runs hb"
[[ "$OWNERS" =~ ^[A-Za-z0-9_.,-]+$ ]] || die "--owners must be a comma list of GitHub owners"
[[ "$PERMISSIONS" =~ ^[a-z_:,]*$ ]] || die "--permissions must look like contents:write,pull_requests:write"
[ -z "$API_URL" ] || [[ "$API_URL" =~ ^https?://[A-Za-z0-9.:_-]+/?$ ]] || die "--api-url must be http(s)://host[:port]"
[ "$DRY_RUN" = 1 ] || [ "$(id -u)" -eq 0 ] || die "run with sudo (creates a system user, /opt, /etc and a service)"
[ -f "$KEY" ] || die "no key file at $KEY"
# The key must already be private where it lies; a key that others could read may have been copied (stop, rotate it).
mode="$(stat -c %a "$KEY")"
[ "$mode" = 400 ] || [ "$mode" = 600 ] || die "$KEY has mode $mode; it must be 0400 or 0600 (if others could read it, generate a new key)"
grep -q -- "-----BEGIN .*PRIVATE KEY-----" "$KEY" || die "$KEY is not a PEM private key"
case "$PYTHON_BIN" in /home/*|/root/*|/Users/*) die "--python must live outside home directories" ;; /*) ;; *) die "--python must be an absolute path" ;; esac
"$PYTHON_BIN" -c 'import sys; sys.exit(0 if sys.version_info >= (3, 11) else 1)' || die "$PYTHON_BIN is not Python 3.11+"
for f in __init__.py github_app.py github_app_broker.py http_client.py rs256.py; do
  [ -f "$SRC/$f" ] || die "run this from a Hibernaut checkout ($SRC/$f is missing)"
done

if ! id -u "$SVC_USER" >/dev/null 2>&1; then
  run useradd --system --user-group --no-create-home --home-dir /nonexistent --shell /usr/sbin/nologin "$SVC_USER"
fi

# Root-owned code: the hb user can change its own checkout, so the broker never runs code from it.
run install -d -o root -g root -m 0755 "$PREFIX" "$PREFIX/bin" "$PREFIX/src" "$PREFIX/src/switchboard"
for f in __init__.py github_app.py github_app_broker.py http_client.py rs256.py; do
  run install -o root -g root -m 0644 "$SRC/$f" "$PREFIX/src/switchboard/$f"
done
launcher="#!$PYTHON_BIN -I
import sys
sys.path.insert(0, \"$PREFIX/src\")
from switchboard.github_app_broker import main
raise SystemExit(main())"
if [ "$DRY_RUN" = 1 ]; then echo "+ write $LAUNCHER"; else
  printf '%s\n' "$launcher" > "$LAUNCHER.tmp"; chown root:root "$LAUNCHER.tmp"; chmod 0755 "$LAUNCHER.tmp"
  mv "$LAUNCHER.tmp" "$LAUNCHER"
fi

run install -d -o root -g "$SVC_USER" -m 0750 "$ETC"
run install -o "$SVC_USER" -g "$SVC_USER" -m 0400 "$KEY" "$ETC/app.pem"
config="# Written by deploy/linux/install-github-app-broker.sh; public IDs and paths only.
APP_ID=$APP_ID
KEY_FILE=$ETC/app.pem
OWNERS=$OWNERS
ALLOWED_USERS=$HB_USER
SOCKET=/run/hibernaut-github-app/broker.sock
PERMISSIONS=$PERMISSIONS"
[ -z "$API_URL" ] || config="$config
API_URL=$API_URL"
if [ "$DRY_RUN" = 1 ]; then echo "+ write $ETC/broker.env"; else
  printf '%s\n' "$config" > "$ETC/broker.env.tmp"; chown "root:$SVC_USER" "$ETC/broker.env.tmp"
  chmod 0640 "$ETC/broker.env.tmp"; mv "$ETC/broker.env.tmp" "$ETC/broker.env"
fi

if [ "$DRY_RUN" = 0 ]; then
  runuser -u "$SVC_USER" -- "$LAUNCHER" --config "$ETC/broker.env" --check
  # The point of the broker: the hb user must not be able to read the key.
  if runuser -u "$HB_USER" -- test -r "$ETC/app.pem"; then die "$HB_USER can read $ETC/app.pem"; fi
fi

if [ "$SERVICE" = 1 ]; then
  run install -o root -g root -m 0644 "$HERE/systemd-system/hibernaut-github-app.service" "$UNIT"
  run systemctl daemon-reload
  run systemctl enable --now hibernaut-github-app.service
  run systemctl restart hibernaut-github-app.service
fi

cat <<DONE
GitHub App broker installed: key $ETC/app.pem (only $SVC_USER can read it), answers $HB_USER.
Delete the copy you installed from: shred -u $KEY
As $HB_USER, check: ~/.local/lib/hibernaut-bin/gh api repos/kun-g/hibernaut --jq .full_name
DONE
