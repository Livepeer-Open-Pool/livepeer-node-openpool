#!/usr/bin/env bash
# Downloads the livepeer/node release named in NODE_VERSION, checks it against
# the release's own checksums, and unpacks it into .node/<version>/. Prints the
# path of its `livepeer` executable. Does nothing if it is already there.
#
# The tests that run a real node take that path in OPENPOOL_TEST_NODE_BIN;
# `make node-check` sets it.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
version="$(tr -d '[:space:]' < "$root/NODE_VERSION")"
case "$(uname -m)" in
  x86_64) arch=amd64 ;;
  aarch64 | arm64) arch=arm64 ;;
  *) echo "no livepeer/node release for $(uname -m)" >&2; exit 1 ;;
esac
[ "$(uname -s)" = Linux ] || { echo "livepeer/node is released for Linux only; build it from source and set OPENPOOL_TEST_NODE_BIN" >&2; exit 1; }

dest="$root/.node/$version"
bin="$dest/bin/livepeer"
if [ ! -x "$bin" ]; then
  archive="livepeer-$version-linux-$arch.tar.gz"
  base="https://github.com/livepeer/node/releases/download/$version"
  work="$(mktemp -d)"
  trap 'rm -rf "$work"' EXIT
  curl -fsSL --retry 3 -o "$work/$archive" "$base/$archive"
  curl -fsSL --retry 3 -o "$work/SHA256SUMS" "$base/SHA256SUMS"
  (cd "$work" && sha256sum --check --ignore-missing --status SHA256SUMS) || { echo "$archive does not match the release's checksum" >&2; exit 1; }
  mkdir -p "$dest"
  tar -xzf "$work/$archive" -C "$dest" --strip-components=1
fi
echo "$bin"
