#!/usr/bin/env bash
# Exercise the signed Unix installer in an empty home, using a throwaway key.
set -euo pipefail
target=$1
# macOS ships LibreSSL as `openssl`, without ed25519 signing of raw input.
ossl=openssl
if [ "$(uname -s)" = Darwin ]; then
  ossl="$(brew --prefix openssl@3)/bin/openssl"
  [ -x "$ossl" ] || { brew install openssl@3; ossl="$(brew --prefix openssl@3)/bin/openssl"; }
fi
W="$RUNNER_TEMP/smoke"
A="$W/assets"
mkdir -p "$A"
"$ossl" genpkey -algorithm ed25519 -out "$W/key.pem"
key=$("$ossl" pkey -in "$W/key.pem" -pubout -outform DER | tail -c 32 | od -An -v -tx1 | tr -d ' \n')
version=$(sed -n '/^\[package\]/,/^\[/s/^version = "\(.*\)"$/\1/p' Cargo.toml | head -n 1)
CATALY_RELEASE_KEY="$key" CATALY_COMMIT="$GITHUB_SHA" SOURCE_DATE_EPOCH=$(git log -1 --format=%ct) \
  cargo build --locked --release --features voice
cp target/release/cataly "$A/cataly-$version-$target"
target/release/cataly extension > "$A/cataly-$version.ts"
( cd "$A"
  if command -v sha256sum > /dev/null; then sum() { sha256sum "$1"; }; else sum() { shasum -a 256 "$1"; }; fi
  for f in *; do printf '%s  %s\n' "$(sum "$f" | cut -d' ' -f1)" "$f"; done > SHA256SUMS
  "$ossl" pkeyutl -sign -rawin -inkey "$W/key.pem" -in SHA256SUMS -out "$W/sig.bin"
  od -An -v -tx1 "$W/sig.bin" | tr -d ' \n' > SHA256SUMS.sig )
export HOME="$W/home" XDG_CONFIG_HOME="$W/config" XDG_STATE_HOME="$W/state" XDG_RUNTIME_DIR="$W/run"
mkdir -p "$HOME" "$XDG_CONFIG_HOME/cataly" "$XDG_STATE_HOME" "$XDG_RUNTIME_DIR"
sh install.sh "$A"
c="$HOME/.local/bin/cataly"
"$c" version
"$c" version --json | jq -e --arg v "$version" --arg t "$target" --arg c "$GITHUB_SHA" \
  '.version == $v and .target == $t and .commit == $c'
: > "$XDG_CONFIG_HOME/cataly/config.toml"
chmod 600 "$XDG_CONFIG_HOME/cataly/config.toml"
"$c" hub 2> "$W/hub.err" &
P=$!
for _ in $(seq 500); do "$c" status > /dev/null 2>&1 && break; sleep 0.02; done
# Health answers with its checks; without OMP or a bot here it reports warnings and exits 1.
"$c" health || true
"$c" health --json > "$W/health.json" || true
jq -e '.checks | length > 0' "$W/health.json"
kill -TERM "$P"
wait "$P"
