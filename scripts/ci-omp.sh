#!/usr/bin/env bash
# Install the stock OMP used by the contract jobs. Only the binary is cached.
set -euo pipefail

dir="$RUNNER_TEMP/omp"
if [ "$RUNNER_OS" = Windows ]; then dir="$(cygpath -u "$dir")"; fi
mkdir -p "$dir"
cd "$dir"
echo "OMP release: $TAG"

download() {
  local file=$1 attempt status rc
  for attempt in 1 2 3; do
    # Avoid the HTTP/2 stream resets seen on large GitHub release downloads.
    if status=$(curl --http1.1 --proto '=https' --proto-redir '=https' -fsSL \
        --connect-timeout 10 --max-time 180 -w '%{http_code}' -o "$file.part" \
        "https://github.com/can1357/oh-my-pi/releases/download/$TAG/$file"); then
      mv "$file.part" "$file"
      return
    else
      rc=$?
    fi
    # Retry only connection, transfer and transient HTTP failures, never a bad digest.
    case "$rc:$status" in
      5:*|6:*|7:*|16:*|18:*|28:*|52:*|55:*|56:*|92:*|22:408|22:429|22:500|22:502|22:503|22:504) ;;
      *) return "$rc" ;;
    esac
    if [ "$attempt" = 3 ]; then return "$rc"; fi
    echo "Transient download failure for $file (curl $rc, HTTP $status); retrying" >&2
    sleep "$((attempt * 2))"
  done
}

download SHA256SUMS.txt
# Require a single exact match, including on cache hits. Normalize CRLF for sha256sum.
awk -v asset="$ASSET" '{ sub(/\r$/, ""); if ($2 == asset || $2 == "*" asset) print }' SHA256SUMS.txt > expected.txt
test "$(wc -l < expected.txt)" -eq 1
if [ ! -f "$ASSET" ]; then download "$ASSET"; fi
if command -v sha256sum > /dev/null; then sha256sum -c expected.txt; else shasum -a 256 -c expected.txt; fi
chmod 755 "$ASSET"
"./$ASSET" --version
if [ "$RUNNER_OS" = Windows ]; then dir="$(pwd -W)"; fi
printf 'CATALY_CONTRACT_OMP_PATH=%s/%s\n' "$dir" "$ASSET" >> "$GITHUB_ENV"
