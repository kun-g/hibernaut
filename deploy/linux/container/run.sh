#!/bin/bash
# Runs inside the acceptance container as hibernaut (acceptance.sh starts it): clones the workspace the way the server
# does (from /ws, a clone of kun-g/workspace mounted read-only), copies the hb checkout into it, clones a private
# repository through the /opt helper alone (first_clone.py: what the server does before hb has a checkout), installs the
# deploy/linux files (after checking that install.sh refuses what it must) and the official orca-server, starts
# headless Orca the way hibernaut-orca.service does, then runs
#   1. the Linux smoke tests (阶段 0 t2/t3) with the ccpeer pidDomain, GitHub App, config and unit tests,
#   2. make_config on the Mac's config (when /mac/hibernaut.toml is mounted) and --check against the real workspace
#      clone, with no stand-ins, then Dokploy through the credential proxy (dokploy_check.py), plus the workspace
#      tools' own tests on Linux,
#   3. one full ticket through the hb daemon (full_ticket.py),
#   4. the same peer smoke test against ccpeer without the L1 fix, which must fail.
set -euo pipefail
status=0
expect_fail() {  # expect_fail WHAT TEXT_THE_REFUSAL_MUST_CONTAIN COMMAND...
  local what="$1" want="$2" out; shift 2
  if out="$("$@" 2>&1)"; then echo "FAIL: $what was accepted"; status=1
  elif [[ "$out" != *"$want"* ]]; then echo "FAIL: $what failed for another reason: $out"; status=1
  else echo "ok: $what refused: $(printf '%s' "$out" | tail -n 1)"; fi
}
git config --global user.email hb@example.invalid; git config --global user.name hb; git config --global init.defaultBranch main

WS="$HOME/workspace"
# Step 2 checks the config against the real workspace and runs its tools' tests: without them this is no acceptance.
[ -d /ws/.git ] || { echo "FAIL: /ws is not a clone of kun-g/workspace (deploy/linux/README.md, 验收)"; exit 1; }
[ -r /mac/hibernaut.toml ] || { echo "FAIL: /mac/hibernaut.toml is not mounted (deploy/linux/README.md, 验收)"; exit 1; }
# /ws belongs to the host's user; reading it is all this clone does.
git -c safe.directory='*' clone -q /ws "$WS"
echo "== workspace: $(git -C "$WS" log --oneline -1) ($(git -C "$WS" rev-parse --abbrev-ref HEAD))"
for tool in model_policy/test_model_policy.py idle_work/test_idle_work.py; do
  [ -f "$WS/runtime/tools/$tool" ] || { echo "FAIL: the workspace clone has no runtime/tools/$tool (check out a branch that has it)"; exit 1; }
done
HB="$WS/runtime/repos/hibernaut"
mkdir -p "$HB"
tar -C /src --warning=no-file-changed --exclude=.venv --exclude=.git --exclude='__pycache__' --exclude=.pytest_cache \
  -cf - . | tar -C "$HB" -xf - || [ "${PIPESTATUS[0]}" = 1 ]
/src/deploy/linux/container/install_orca.sh

echo "== before install.sh: a private clone through the helper install-github-app-broker.sh set up"
/usr/bin/python3 /src/deploy/linux/container/first_clone.py || status=1

echo "== install.sh: what it must refuse, then the install"
CONF="$HOME/.config/hibernaut"
install -d -m 0700 "$CONF"
install -m 0644 /dev/null "$CONF/hb.env"
expect_fail "a secret file others can read" "must belong to hibernaut with mode 0400 or 0600" "$HB/deploy/linux/install.sh"
chmod 0400 "$CONF/hb.env"
old_gh="$HOME/old-gh"; printf '#!/bin/sh\necho "gh version 2.45.0 (2024-03-04)"\n' > "$old_gh"; chmod 0755 "$old_gh"
echo "$(cat /etc/ubuntu-gh-candidate) (Ubuntu's own package; the stub below answers like it)"
expect_fail "Ubuntu's gh 2.45.0" "older than 2.50.0" env HIBERNAUT_GITHUB_APP_GH="$old_gh" "$HB/deploy/linux/install.sh"
expect_fail "a borrowed HOME" "run it in a login shell" env HOME=/tmp "$HB/deploy/linux/install.sh"
# The production Switchboard tokens come at the cutover only, never next to a shadow config.
chmod 0600 "$CONF/hb.env"; printf 'SWITCHBOARD_RELAY_TOKEN=prod-relay-token\n' > "$CONF/hb.env"; chmod 0400 "$CONF/hb.env"
expect_fail "Switchboard tokens in hb.env before the cutover" "is not a live config" "$HB/deploy/linux/install.sh"
chmod 0600 "$CONF/hb.env"; : > "$CONF/hb.env"; chmod 0400 "$CONF/hb.env"
echo "gh: $(/usr/bin/gh --version | head -n 1)"
"$HB/deploy/linux/install.sh"
[ "$(git config --file "$HOME/.gitconfig" --get-all credential.https://github.com.helper | tail -n 1)" \
  = "$HOME/.local/lib/hibernaut-bin/git-credential-hibernaut" ] \
  && echo "ok: git asks the checkout's App helper for github.com, by absolute path" \
  || { echo "FAIL: credential helper not set"; status=1; }

BIN="$HOME/.local/lib/hibernaut-bin"
export PATH="$BIN:$HOME/.local/bin:/usr/local/bin:/usr/bin:/bin"
echo "== $(uname -m) $(. /etc/os-release; echo "$PRETTY_NAME") $(python3 -V) orca $(cat "$HOME"/.local/lib/orca-server/VERSION)"
nohup orca serve --bind 127.0.0.1 --no-pairing > "$HOME/orca-serve.log" 2>&1 &
for _ in $(seq 1 120); do orca repo list --json >/dev/null 2>&1 && break; sleep 1; done
orca repo list --json >/dev/null || { cat "$HOME/orca-serve.log"; exit 1; }
grep -m2 -E 'server ready|Terminal daemon' "$HOME/orca-serve.log" || true
cd "$HB"
PYTEST=("$HOME/.venv-test/bin/python" -m pytest -p no:cacheprovider -o addopts="" -q)
echo "== 1. smoke tests"
HB_ORCA_SMOKE=1 "${PYTEST[@]}" -v tests/integration/linux_orca_paths tests/integration/linux_orca_peer \
  tests/unit/ccpeer_pid_domain tests/integration/ccpeer_pid_domain tests/unit/github_app_broker \
  tests/unit/github_app_identity tests/integration/github_app_shim tests/unit/linux_make_config tests/unit/linux_units \
  tests/integration/linux_workspace_pull tests/integration/linux_install tests/integration/linux_broker_install \
  tests/integration/linux_shadow_tokens tests/unit/shadow_switchboard_tokens tests/integration/linux_dokploy_proxy_install \
  tests/unit/dokploy_proxy tests/unit/dokploy_ops_env tests/unit/dokploy_config || status=1
echo "== 2. the Linux config against the workspace clone"
config="$HOME/linux-hibernaut.toml"
python3 deploy/linux/make_config.py /mac/hibernaut.toml "$config" --home "$HOME" || status=1
python3 - "$config" <<'PY' || status=1
import sys, tomllib
data = tomllib.load(open(sys.argv[1], "rb"))
on = [k for k in ("switchboard", "gdrive") if data.get(k, {}).get("enabled")]
on += [t["name"] for t in data.get("timers", []) if t.get("enabled", True)]
print("shadow: production queues and timers off" if not on else f"FAIL: still on in the shadow config: {on}")
sys.exit(1 if on else 0)
PY
# No stand-ins: whatever the config needs from the workspace has to be in the clone.
out=$(PYTHONPATH=src python3 -m agent_runtime.app.main --config "$config" --check 2>&1) || true
echo "$out"
case "$out" in OK*) ;; *) status=1 ;; esac
echo "-- Dokploy through the credential proxy, as the ops_tools inbox runs it"
python3 deploy/linux/container/dokploy_check.py "$config" || status=1
rm -f "$config"
echo "-- the workspace tools hb runs, tested on Linux"
(cd "$WS/runtime/tools/model_policy" && "${PYTEST[@]}" test_model_policy.py) || status=1
(cd "$WS/runtime/tools/idle_work" && "${PYTEST[@]}" test_idle_work.py) || status=1
echo "== 3. full ticket"
"$HOME/.venv-test/bin/python" deploy/linux/container/full_ticket.py || status=1
echo "== 4. without the L1 fix the peer smoke test must fail"
sed -i 's/self._pid_domain = pid_domain()/self._pid_domain = sys.platform/' src/ccpeer/receiver.py
if HB_ORCA_SMOKE=1 "${PYTEST[@]}" tests/integration/linux_orca_peer >/dev/null 2>&1; then
  echo "FAIL: the peer smoke test passed with ccpeer writing pidDomain=sys.platform"; status=1
else
  echo "ok: with pidDomain=sys.platform the session refuses the receiver, as Claude Code would"
fi
exit $status
