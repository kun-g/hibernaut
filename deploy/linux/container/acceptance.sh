#!/bin/bash
# Container entry (as root): a CA and certificate for github.com, mapped to 127.0.0.1 by `docker run --add-host`, so
# git talks to git_https_server.py exactly as to GitHub; the GitHub App broker, installed by
# install-github-app-broker.sh and run as its own user; the Dokploy credential proxy, installed by
# deploy/dokploy-proxy/install.sh in front of fake_dokploy.py and run as its own user; the checks that need another user (ledger); then run.sh as
# hibernaut. Nothing here leaves the container.
set -euo pipefail
ca=/root/ca; mkdir -p "$ca"; cd "$ca"
# Backdated: the VM clock under colima can step back several seconds, and a certificate whose notBefore is "now" then
# fails verification for a moment (seen as a delivery stuck on "server certificate verification failed").
cat > ca.cnf <<CNF
[ca]
default_ca = local
[local]
database = $ca/index.txt
new_certs_dir = $ca
serial = $ca/serial
default_md = sha256
policy = anything
[anything]
commonName = supplied
[root]
basicConstraints = critical,CA:TRUE
keyUsage = critical,keyCertSign,cRLSign
[leaf]
subjectAltName = DNS:github.com
CNF
: > index.txt; echo 01 > serial
dates=(-startdate 20200101000000Z -enddate 20991231000000Z)
openssl req -new -newkey rsa:2048 -nodes -keyout ca.key -out ca.csr -subj "/CN=hb acceptance CA" 2>/dev/null
openssl ca -batch -config ca.cnf -selfsign -keyfile ca.key -in ca.csr -out ca.crt -extensions root -notext \
  "${dates[@]}" 2>/dev/null
openssl req -new -newkey rsa:2048 -nodes -keyout gh.key -out gh.csr -subj "/CN=github.com" 2>/dev/null
openssl ca -batch -config ca.cnf -cert ca.crt -keyfile ca.key -in gh.csr -out gh.crt -extensions leaf -notext \
  "${dates[@]}" 2>/dev/null
cp ca.crt /usr/local/share/ca-certificates/hb-acceptance.crt && update-ca-certificates >/dev/null 2>&1
H=/home/hibernaut
status=0
expect_fail() {  # expect_fail WHAT TEXT_THE_REFUSAL_MUST_CONTAIN COMMAND...
  local what="$1" want="$2" out; shift 2
  if out="$("$@" 2>&1)"; then echo "FAIL: $what was accepted"; status=1
  elif [[ "$out" != *"$want"* ]]; then echo "FAIL: $what failed for another reason: $out"; status=1
  else echo "ok: $what refused: $(printf '%s' "$out" | tail -n 1)"; fi
}

echo "== 0. as root: the GitHub App broker under its own user, and the other user (ledger)"
install -d -m 0700 /root/app
# The App key is made here, as root; hibernaut only gets its public half, for the fake GitHub API.
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=/src python3 -c '
import json
from pathlib import Path
from tests.support.github_app_fake import make_key
key = make_key(2048)
Path("/root/app/app.pem").write_text(key.pem)
Path("/root/app/public.json").write_text(json.dumps({"n": str(key.n), "e": key.e, "app_id": "12345"}))'
broker_install=(/src/deploy/linux/install-github-app-broker.sh --key /root/app/app.pem --app-id 12345 --hb-user hibernaut
                --owners kun-g --api-url http://127.0.0.1:18080 --no-service)
chmod 0644 /root/app/app.pem
expect_fail "a broker install with an App key others can read" "must be 0400 or 0600" "${broker_install[@]}"
chmod 0600 /root/app/app.pem
expect_fail "a broker install for ledger" "--hb-user ledger is reserved" \
  "${broker_install[@]/#hibernaut/ledger}"
# Code copied into /opt from a checkout hibernaut can change would let it change what the broker runs.
own=/home/hibernaut/hb-own-checkout; mkdir "$own"
tar -C /src -cf - deploy/linux src/switchboard src/agent_runtime/__init__.py src/agent_runtime/app/__init__.py \
  src/agent_runtime/app/github_app_identity.py | tar -C "$own" -xf -
chown -R hibernaut:hibernaut "$own"
expect_fail "a broker install from hibernaut's own checkout" "belongs to hibernaut" \
  "$own/deploy/linux/install-github-app-broker.sh" "${broker_install[@]:1}"
rm -rf "$own"
"${broker_install[@]}"
rm -f /root/app/app.pem
install -o hibernaut -g hibernaut -m 0644 /root/app/public.json "$H/app-public.json"
# What systemd's RuntimeDirectory= makes on the server.
install -d -o hb-github-app -g hb-github-app -m 0755 /run/hibernaut-github-app
runuser -u hb-github-app -- /opt/hibernaut-github-app/bin/hibernaut-github-app-broker \
  --config /etc/hibernaut-github-app/broker.env > /root/broker.log 2>&1 &
for _ in $(seq 1 50); do [ -S /run/hibernaut-github-app/broker.sock ] && break; sleep 0.2; done
[ -S /run/hibernaut-github-app/broker.sock ] || { cat /root/broker.log; exit 1; }
echo "broker: key $(stat -c '%U %a' /etc/hibernaut-github-app/app.pem), dir $(stat -c '%U:%G %a' /etc/hibernaut-github-app)"
expect_fail "ledger asking the broker for a token" "may not ask for GitHub App tokens" \
  runuser -u ledger -- /src/deploy/linux/bin/gh api repos/kun-g/demo
expect_fail "ledger reading the App key" "Permission denied" runuser -u ledger -- cat /etc/hibernaut-github-app/app.pem

# The other user's git config must come out of every install attempt byte for byte.
printf '[user]\n\tname = ledger\n' > /home/ledger/.gitconfig; chown ledger:ledger /home/ledger/.gitconfig
before="$(sha256sum /home/ledger/.gitconfig)"
expect_fail "install.sh run by ledger" "this installs for hibernaut but runs as ledger" \
  runuser -u ledger -- env HOME=/home/ledger /src/deploy/linux/install.sh
expect_fail "install.sh run by ledger for itself" "--user ledger is reserved" \
  runuser -u ledger -- env HOME=/home/ledger /src/deploy/linux/install.sh --user ledger
if [ "$before" = "$(sha256sum /home/ledger/.gitconfig)" ]; then echo "ok: ledger's ~/.gitconfig unchanged"
else echo "FAIL: ledger's ~/.gitconfig changed"; status=1; fi
[ ! -e /home/ledger/.config/hibernaut ] || { echo "FAIL: install.sh wrote into ledger's home"; status=1; }

echo "== 0b. as root: the Dokploy proxy under its own user, in front of a fake Dokploy"
install -d -m 0700 /root/dokploy
# The stand-in for the real API key: made here as root, never shown, never given to hibernaut.
(umask 077; od -An -tx1 -N24 /dev/urandom | tr -d ' \n' > /root/dokploy/token)
python3 /src/deploy/linux/container/fake_dokploy.py --port 18300 --token-file /root/dokploy/token \
  --log /root/dokploy/requests.jsonl &
# The copy handed to the installer, destroyed afterwards as README step 7 says; the fake keeps its own.
install -m 0400 /root/dokploy/token /root/dokploy/upload.token
dokploy_install=(/src/deploy/dokploy-proxy/install.sh --token-file /root/dokploy/upload.token --hb-user hibernaut
                 --base-url http://127.0.0.1:18300 --no-service)
chmod 0644 /root/dokploy/upload.token
expect_fail "a Dokploy proxy install with a token others can read" "must be 0400 or 0600" "${dokploy_install[@]}"
chmod 0400 /root/dokploy/upload.token
expect_fail "a Dokploy proxy install for ledger" "--hb-user ledger is reserved" "${dokploy_install[@]/#hibernaut/ledger}"
expect_fail "a Dokploy proxy sending the token over plain http" "--base-url must be https" \
  "${dokploy_install[@]:0:5}" --base-url http://dokploy.example.com --no-service
expect_fail "hb as the account that may change Dokploy" "--writer-user must be an account other than hb's" \
  "${dokploy_install[@]}" --writer-user hibernaut
"${dokploy_install[@]}"
shred -u /root/dokploy/upload.token
# The cutover: a writer account of its own, the stored token kept (the original file is gone).
useradd -m -s /bin/bash hb-ops-writer && chmod 0700 /home/hb-ops-writer
/src/deploy/dokploy-proxy/install.sh --hb-user hibernaut --writer-user hb-ops-writer --base-url http://127.0.0.1:18300 \
  --no-service
runuser -u hb-dokploy -- /opt/hibernaut-dokploy-proxy/bin/hibernaut-dokploy-proxy \
  --config /etc/hibernaut-dokploy-proxy/proxy.env > /root/dokploy/proxy.log 2>&1 &
for _ in $(seq 1 50); do curl -s -o /dev/null http://127.0.0.1:9200/ && break; sleep 0.2; done
echo "dokploy proxy: token $(stat -c '%U %a' /etc/hibernaut-dokploy-proxy/token), dir $(stat -c '%U:%G %a' /etc/hibernaut-dokploy-proxy)," \
  "hb copy $(stat -c '%U %a' "$H/.config/hibernaut/dokploy-proxy.token")," \
  "writer copy $(stat -c '%U %a' /home/hb-ops-writer/.config/hibernaut-dokploy/writer.token)"
expect_fail "ledger reading the Dokploy token" "Permission denied" runuser -u ledger -- cat /etc/hibernaut-dokploy-proxy/token
# Another local user that has seen the client token (it is in curl's argv while the script runs) is still refused.
install -o ledger -m 0400 /etc/hibernaut-dokploy-proxy/client.token /home/ledger/seen.token
expect_fail "ledger calling the proxy with hb's client token" "only the hb user" \
  runuser -u ledger -- sh -c 'curl -s -H "x-api-key: $(cat /home/ledger/seen.token)" \
    "http://127.0.0.1:9200/api/deployment.all?applicationId=app-1"; exit 1'
rm -f /home/ledger/seen.token

install -o hibernaut -g hibernaut -d "$H/git-remote"
install -o hibernaut -g hibernaut -m 0600 /dev/null "$H/git-server.jsonl"
install -o hibernaut -g hibernaut -m 0600 /dev/null "$H/issued-tokens"
python3 /src/deploy/linux/container/git_https_server.py --root "$H/git-remote" --cert gh.crt --key gh.key \
  --tokens "$H/issued-tokens" --log "$H/git-server.jsonl" --user hibernaut &
cd "$H"
runuser -u hibernaut -- env HOME="$H" /src/deploy/linux/container/run.sh "$@" || status=1
echo "== after run.sh: the writer account deploys; what hibernaut held and what reached the fake Dokploy"
if out="$(runuser -u hb-ops-writer -- sh -c 'cd / && DOKPLOY_BASE_URL=http://127.0.0.1:9200 \
      DOKPLOY_API_TOKEN="$(cat /home/hb-ops-writer/.config/hibernaut-dokploy/writer.token)" \
      bash /ws/skills/dokploy/scripts/dokploy-api.sh app-deploy app-1' 2>&1)"; then
  echo "ok: the writer account's deploy went through: $(printf '%s' "$out" | tail -n 1)"
else echo "FAIL: the writer account's deploy: $out"; status=1; fi
if grep -rqF -- "$(cat /root/dokploy/token)" "$H" 2>/dev/null; then echo "FAIL: the Dokploy token is somewhere in $H"; status=1
else echo "ok: the Dokploy token is nowhere in $H"; fi
python3 - /root/dokploy/requests.jsonl <<'PY' || status=1
import json, sys
seen = [json.loads(line) for line in open(sys.argv[1])]
reads = [r for r in seen if r["method"] == "GET" and r["path"].startswith("/api/deployment.all")]
posts = [r["path"] for r in seen if r["method"] == "POST"]
bad = [r for r in seen if not r["real_token"]]
print(f"fake Dokploy: {len(seen)} requests, {len(reads)} deployment reads, POSTs {posts} (the writer's only), "
      f"all with the real token: {not bad}")
sys.exit(0 if reads and posts == ["/api/application.deploy"] and not bad else 1)
PY
echo "== exit $status"
exit $status
