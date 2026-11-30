#!/usr/bin/env bash
# Installs Hibernaut's user services on a Linux host, as the account that runs hb (no sudo). Idempotent; --dry-run
# prints what it would do. Never writes a secret: it creates empty 0400/0600 files and templates for a person to fill.
# What a person does before and after (sudo steps, logins, tokens): deploy/linux/README.md
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CHECKOUT="$(cd "$HERE/../.." && pwd)"
CONF="$HOME/.config/hibernaut"
UNITS="$HOME/.config/systemd/user"
BIN_LINK="$HOME/.local/lib/hibernaut-bin"
DRY_RUN=0 ENABLE=1 START=0 GEMINI=0

usage() {
  cat <<'USAGE'
deploy/linux/install.sh [--dry-run] [--no-enable] [--start] [--with-gemini]

  --dry-run      print the actions without doing them
  --no-enable    install the units without enabling them
  --start        start the enabled units now (otherwise at the next boot or `systemctl --user start ...`)
  --with-gemini  also enable the Gemini gateway and its tunnel (stage 4: only after the Mac's tunnel is stopped)
USAGE
}

while [ $# -gt 0 ]; do
  case "$1" in
    --dry-run) DRY_RUN=1 ;;
    --no-enable) ENABLE=0 ;;
    --start) START=1 ;;
    --with-gemini) GEMINI=1 ;;
    -h|--help) usage; exit 0 ;;
    *) usage >&2; echo "install.sh: unknown option $1" >&2; exit 2 ;;
  esac
  shift
done

die() { echo "install.sh: $*" >&2; exit 1; }
run() { if [ "$DRY_RUN" = 1 ]; then printf '+'; printf ' %q' "$@"; printf '\n'; else "$@"; fi; }

[ "$(uname -s)" = Linux ] || die "Linux only; on macOS Hibernaut runs from launchd (deploy/ccpeer, run-supervisor.sh)"
[ "$(id -u)" != 0 ] || die "run as the account that runs Hibernaut, not root"

# A file a person fills later: created empty with its final mode, never overwritten.
placeholder() {
  local path="$1" mode="$2" template="${3:-}"
  [ -e "$path" ] && return 0
  if [ -n "$template" ]; then run install -m "$mode" "$template" "$path"; else run install -m "$mode" /dev/null "$path"; fi
}

# A random local token only this host's processes use (方案 B K12); kept when present.
local_token() {
  local path="$1"
  [ -e "$path" ] && return 0
  if [ "$DRY_RUN" = 1 ]; then echo "+ new random token -> $path (0400)"; return 0; fi
  (umask 077; head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n' > "$path"; echo >> "$path")
  chmod 0400 "$path"
}

run install -d -m 0700 "$CONF" "$CONF/memory-model-proxy"
run install -d -m 0755 "$UNITS" "$HOME/.local/bin" "$HOME/.local/lib"
run ln -sfn "$HERE/bin" "$BIN_LINK"

placeholder "$CONF/hb.env" 0400 "$HERE/config/hb.env.example"
placeholder "$CONF/github-app.env" 0600 "$HERE/config/github-app.env.example"
placeholder "$CONF/claude-proxy.env" 0600 "$HERE/config/claude-proxy.env.example"
placeholder "$CONF/magpie-proxy.env" 0600 "$HERE/config/magpie-proxy.env.example"
placeholder "$CONF/orca.env" 0600 "$HERE/config/orca.env.example"
placeholder "$CONF/lisa-shadowsocks.json" 0600 "$HERE/config/lisa-shadowsocks.json.example"
local_token "$CONF/mcp-token"
local_token "$CONF/collaboration-hub.token"

# Every https://github.com/<owner>/<repo> fetch and push goes through the App helper; nothing else is asked.
run git config --global --replace-all credential.https://github.com.helper ''
run git config --global --add credential.https://github.com.helper hibernaut
run git config --global credential.https://github.com.useHttpPath true

for unit in "$HERE"/systemd/*.service "$HERE"/systemd/*.timer; do
  name="$(basename "$unit")"
  if [ "$DRY_RUN" = 1 ]; then echo "+ render $unit -> $UNITS/$name"; continue; fi
  sed -e "s#@CHECKOUT@#$CHECKOUT#g" -e "s#@BIN@#$BIN_LINK#g" "$unit" > "$UNITS/$name.tmp"
  mv "$UNITS/$name.tmp" "$UNITS/$name"
done

ENABLED=(hibernaut-lisa-proxy.service hibernaut-orca.service hibernaut-ccpeer.service hibernaut-magpie.service
         hibernaut-memory-model-proxy.service hibernaut.service hibernaut-workspace-pull.timer)
[ "$GEMINI" = 0 ] || ENABLED+=(hibernaut-gemini-gateway.service hibernaut-gemini-tunnel.service)

if [ "$DRY_RUN" = 0 ] && ! systemctl --user show-environment >/dev/null 2>&1; then
  # A container or a login without a user manager: the files are in place, nothing to enable.
  echo "install.sh: no systemd user manager for $(id -un); units written to $UNITS, not enabled"
else
  run systemctl --user daemon-reload
  if [ "$ENABLE" = 1 ]; then
    run systemctl --user enable "${ENABLED[@]}"
    [ "$START" = 0 ] || run systemctl --user start "${ENABLED[@]}"
  fi
fi

cat <<NEXT
Installed for $(id -un) from $CHECKOUT.
Still to do by a person (deploy/linux/README.md, 第 2 阶段): fill $CONF/hb.env, github-app.env and the App key file,
lisa-shadowsocks.json; sign in to claude and magpie; then \`systemctl --user start hibernaut.service\`.
Without \`sudo loginctl enable-linger $(id -un)\` the services stop when this user logs out.
NEXT
