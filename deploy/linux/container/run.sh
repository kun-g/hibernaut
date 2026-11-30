#!/bin/bash
# Runs inside the acceptance container as hibernaut (acceptance.sh starts it): copies the checkout, installs the
# deploy/linux files and the official orca-server, starts headless Orca the way hibernaut-orca.service does, then runs
#   1. the Linux smoke tests (阶段 0 t2/t3) with the ccpeer pidDomain and GitHub App tests,
#   2. --check on the Linux config made from a macOS one (when /mac/hibernaut.toml is mounted),
#   3. one full ticket through the hb daemon (full_ticket.py),
#   4. the same peer smoke test against ccpeer without the L1 fix, which must fail.
set -euo pipefail
HB="$HOME/workspace/runtime/repos/hibernaut"
mkdir -p "$HB"
tar -C /src --warning=no-file-changed --exclude=.venv --exclude=.git --exclude='__pycache__' --exclude=.pytest_cache \
  -cf - . | tar -C "$HB" -xf - || [ "${PIPESTATUS[0]}" = 1 ]
/src/deploy/linux/container/install_orca.sh
"$HB/deploy/linux/install.sh"
BIN="$HOME/.local/lib/hibernaut-bin"
export PATH="$BIN:$HOME/.local/bin:/usr/local/bin:/usr/bin:/bin"
git config --global user.email hb@example.invalid; git config --global user.name hb; git config --global init.defaultBranch main
echo "== $(uname -m) $(. /etc/os-release; echo "$PRETTY_NAME") $(python3 -V) orca $(cat "$HOME"/.local/lib/orca-server/VERSION)"
nohup orca serve --bind 127.0.0.1 --no-pairing > "$HOME/orca-serve.log" 2>&1 &
for _ in $(seq 1 120); do orca repo list --json >/dev/null 2>&1 && break; sleep 1; done
orca repo list --json >/dev/null || { cat "$HOME/orca-serve.log"; exit 1; }
grep -m2 -E 'server ready|Terminal daemon' "$HOME/orca-serve.log" || true
cd "$HB"
PYTEST=("$HOME/.venv-test/bin/python" -m pytest -p no:cacheprovider -o addopts="" -q)
status=0
echo "== 1. smoke tests"
HB_ORCA_SMOKE=1 "${PYTEST[@]}" -v tests/integration/linux_orca_paths tests/integration/linux_orca_peer \
  tests/unit/ccpeer_pid_domain tests/integration/ccpeer_pid_domain tests/unit/github_app_identity \
  tests/integration/github_app_shim || status=1
if [ -r /mac/hibernaut.toml ]; then
  echo "== 2. --check on the Linux config"
  python3 deploy/linux/make_config.py /mac/hibernaut.toml "$HOME/linux-hibernaut.toml" --home "$HOME" || status=1
  # This container has no ~/workspace clone: each file --check finds missing gets an empty stand-in and is listed,
  # because on the server it has to come from the workspace repository.
  for _ in $(seq 1 20); do
    out=$(PYTHONPATH=src python3 -m agent_runtime.app.main --config "$HOME/linux-hibernaut.toml" --check 2>&1) && break
    missing=$(printf '%s\n' "$out" | sed -n 's/.*no file at \([^)]*\)).*/\1/p' | sed "s#/home/\*\*\*#$HOME#" | head -1)
    [ -n "$missing" ] || break
    echo "stand-in (must be in the workspace clone on the server): $missing"
    mkdir -p "$(dirname "$missing")"; : > "$missing"
  done
  echo "$out"
  case "$out" in OK*) ;; *) status=1 ;; esac
  rm -f "$HOME/linux-hibernaut.toml"
fi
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
