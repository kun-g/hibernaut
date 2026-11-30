#!/usr/bin/env bash
# Installs Hibernaut's user services on a Linux host, as the account that runs hb (no sudo). Idempotent; --dry-run
# prints what it would do. Never writes a secret: it creates empty 0400/0600 files and templates for a person to fill.
# It touches only that account's home: it stops when run as anyone else (another user on the host keeps its git
# config), when the checkout lies outside that home, or when a secret file there is readable by others.
# What a person does before and after (sudo steps, logins, tokens): deploy/linux/README.md
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CHECKOUT="$(cd "$HERE/../.." && pwd)"
HB_USER=hibernaut
# Other services' accounts on codex-lab-sg-1: hb is never installed for them.
RESERVED_USERS=(root ledger)
DRY_RUN=0 ENABLE=1 START=0 GEMINI=0
# hb calls `gh pr checks --json`, which gh has since 2.50.0; Ubuntu 24.04's own package is 2.45.0.
GH_MIN=2.50.0

usage() {
  cat <<'USAGE'
deploy/linux/install.sh [--user NAME] [--dry-run] [--no-enable] [--start] [--with-gemini]

  --user NAME    the account that runs hb (default hibernaut); the script must run as that account

  --dry-run      print the actions without doing them
  --no-enable    install the units without enabling them
  --start        start the enabled units now (otherwise at the next boot or `systemctl --user start ...`)
  --with-gemini  also enable the Gemini gateway and its tunnel (stage 4: only after the Mac's tunnel is stopped)
USAGE
}

while [ $# -gt 0 ]; do
  case "$1" in
    --user) HB_USER="${2:-}"; shift ;;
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
for reserved in "${RESERVED_USERS[@]}"; do
  [ "$HB_USER" != "$reserved" ] || die "--user $HB_USER is reserved for another service on this host; hb runs as its own account"
done
[ "$(id -un)" = "$HB_USER" ] || die "this installs for $HB_USER but runs as $(id -un); run it as $HB_USER (sudo -iu $HB_USER), or pass --user"
# Every path below comes from the passwd entry, not $HOME, so a borrowed HOME cannot point it at another user's files.
HB_HOME="$(getent passwd "$HB_USER" | cut -d: -f6)"
[ -n "$HB_HOME" ] && [ -d "$HB_HOME" ] || die "no home directory for $HB_USER"
[ "$HOME" = "$HB_HOME" ] || die "HOME is $HOME but $HB_USER's home is $HB_HOME; run it in a login shell (sudo -iu $HB_USER)"
case "$CHECKOUT/" in "$HB_HOME"/*) ;; *) die "the checkout $CHECKOUT is outside $HB_HOME" ;; esac
[ "$(stat -c %U "$CHECKOUT")" = "$HB_USER" ] || die "the checkout $CHECKOUT does not belong to $HB_USER"
CONF="$HB_HOME/.config/hibernaut"
UNITS="$HB_HOME/.config/systemd/user"
BIN_LINK="$HB_HOME/.local/lib/hibernaut-bin"
GITCONFIG="$HB_HOME/.gitconfig"

# Files holding a secret (or, for the empty ones, about to): this user's, mode 0400 or 0600, or the install stops.
SECRETS=(hb.env mcp-token collaboration-hub.token lisa-shadowsocks.json)
check_secrets() {
  local name path owner mode bad=()
  for name in "${SECRETS[@]}"; do
    path="$CONF/$name"
    [ -e "$path" ] || continue
    owner="$(stat -c %U "$path")" mode="$(stat -c %a "$path")"
    if [ "$owner" != "$HB_USER" ] || { [ "$mode" != 400 ] && [ "$mode" != 600 ]; }; then
      bad+=("$path ($owner, $mode)")
    fi
  done
  [ ${#bad[@]} -eq 0 ] || die "secret files must belong to $HB_USER with mode 0400 or 0600: ${bad[*]}"
}
[ ! -e "$CONF" ] || check_secrets

# The production Switchboard tokens arrive only at the cutover (第 4 阶段, with a --live config): until then hb.env holds
# none, since the shadow tasks run as this same user. Names only are read here, never the values.
if [ -r "$CONF/hb.env" ] && grep -Eq '^[[:space:]]*(export[[:space:]]+)?SWITCHBOARD_[A-Za-z0-9_]*[[:space:]]*=[[:space:]]*[^[:space:]#]' "$CONF/hb.env"; then
  live="$(python3 -I -c 'import sys, tomllib
try:
    print(tomllib.load(open(sys.argv[1], "rb")).get("switchboard", {}).get("enabled") is True)
except OSError:
    print(False)' "$CHECKOUT/hibernaut.toml")"
  [ "$live" = True ] || die "$CONF/hb.env sets SWITCHBOARD_* but $CHECKOUT/hibernaut.toml is not a live config; the tokens come only at the cutover (deploy/linux/README.md)"
fi

# The real gh behind deploy/linux/bin/gh, found as the shim finds it: environment, github-app.env, /usr/bin/gh.
configured_gh="$( { sed -n 's/^HIBERNAUT_GITHUB_APP_GH=//p' "$CONF/github-app.env" 2>/dev/null || true; } | tail -n 1)"
REAL_GH="${HIBERNAUT_GITHUB_APP_GH:-$configured_gh}"
REAL_GH="${REAL_GH:-/usr/bin/gh}"
gh_version="$( { "$REAL_GH" --version 2>/dev/null || true; } | sed -n 's/^gh version \([0-9][0-9.]*\).*/\1/p' | head -n 1)"
[ -n "$gh_version" ] || die "no gh at $REAL_GH; install gh $GH_MIN or newer from GitHub's apt repository (deploy/linux/README.md)"
if [ "$(printf '%s\n%s\n' "$GH_MIN" "$gh_version" | sort -V | head -n 1)" != "$GH_MIN" ]; then
  die "gh $gh_version at $REAL_GH is older than $GH_MIN (no \`gh pr checks --json\`); upgrade it from GitHub's apt repository (deploy/linux/README.md)"
fi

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
run install -d -m 0755 "$UNITS" "$HB_HOME/.local/bin" "$HB_HOME/.local/lib"
run ln -sfn "$HERE/bin" "$BIN_LINK"

placeholder "$CONF/hb.env" 0400 "$HERE/config/hb.env.example"
placeholder "$CONF/github-app.env" 0600 "$HERE/config/github-app.env.example"
placeholder "$CONF/claude-proxy.env" 0600 "$HERE/config/claude-proxy.env.example"
placeholder "$CONF/magpie-proxy.env" 0600 "$HERE/config/magpie-proxy.env.example"
placeholder "$CONF/orca.env" 0600 "$HERE/config/orca.env.example"
placeholder "$CONF/lisa-shadowsocks.json" 0600 "$HERE/config/lisa-shadowsocks.json.example"
local_token "$CONF/mcp-token"
local_token "$CONF/collaboration-hub.token"

check_secrets

# Every https://github.com/<owner>/<repo> fetch and push goes through the App helper; nothing else is asked. The
# helper is named by absolute path, so git finds it without PATH (install-github-app-broker.sh first pointed it at
# /opt/hibernaut-github-app/bin, for the clones made before this checkout existed; from here on it follows the checkout).
# Written to this user's own file by path: never whatever --global resolves to.
run git config --file "$GITCONFIG" --replace-all credential.https://github.com.helper ''
run git config --file "$GITCONFIG" --add credential.https://github.com.helper "$BIN_LINK/git-credential-hibernaut"
run git config --file "$GITCONFIG" credential.https://github.com.useHttpPath true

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
Still to do by a person (deploy/linux/README.md, 第 2 阶段): the GitHub App broker (sudo
deploy/linux/install-github-app-broker.sh), fill lisa-shadowsocks.json; sign in to claude and magpie;
leave $CONF/hb.env empty until the cutover (第 4 阶段: the Switchboard tokens);
then \`systemctl --user start hibernaut.service\`.
Without \`sudo loginctl enable-linger $(id -un)\` the services stop when this user logs out.
NEXT
