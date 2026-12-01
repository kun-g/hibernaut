#!/bin/sh
# Unpacks the official orca-server release (checksum verified on the host) as ~/.local/bin/orca, as on the server.
set -eu
arch=$(uname -m); case "$arch" in aarch64) a=arm64 ;; x86_64) a=x64 ;; *) echo "unsupported $arch" >&2; exit 1 ;; esac
mkdir -p "$HOME/.local/lib" "$HOME/.local/bin"
tar -xzf "/dist/orca-server-linux-$a.tar.gz" -C "$HOME/.local/lib"
ln -sfn "$(ls -d "$HOME"/.local/lib/orca-server-*-linux-$a)" "$HOME/.local/lib/orca-server"
ln -sfn "$HOME/.local/lib/orca-server/bin/orca-ide" "$HOME/.local/bin/orca"
