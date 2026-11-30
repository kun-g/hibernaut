#!/bin/bash
# Container entry (as root): a CA and certificate for github.com, mapped to 127.0.0.1 by `docker run --add-host`, so
# git talks to git_https_server.py exactly as to GitHub; then run.sh as hibernaut. Nothing here leaves the container.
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
install -o hibernaut -g hibernaut -d "$H/git-remote"
install -o hibernaut -g hibernaut -m 0600 /dev/null "$H/git-server.jsonl"
install -o hibernaut -g hibernaut -m 0600 /dev/null "$H/issued-tokens"
python3 /src/deploy/linux/container/git_https_server.py --root "$H/git-remote" --cert gh.crt --key gh.key \
  --tokens "$H/issued-tokens" --log "$H/git-server.jsonl" --user hibernaut &
cd "$H"
exec runuser -u hibernaut -- env HOME="$H" /src/deploy/linux/container/run.sh "$@"
