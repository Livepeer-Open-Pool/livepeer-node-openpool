#!/usr/bin/env bash
# Runs a whole pool on this machine and takes one member from signing up to
# being paid: a Livepeer devnet, an unmodified livepeer/node on-chain, the
# edge, Kafka, the pool service, the member agent with a real app and tunnel,
# and a customer paying with real tickets through a livepeer signer. See
# test/e2e/openpool_test.go for what each step shows.
#
#   ./e2e.sh              run it
#   ./e2e.sh keep-logs    run it and keep every process's log in .e2e/
#
# Needs Go, Docker with the compose plugin, and network access to pull the
# devnet, Kafka, registry and echo images and the livepeer/node release
# NODE_VERSION names. Takes five to ten minutes.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$root"

if [ "${1:-}" = "keep-logs" ]; then
  export OPENPOOL_E2E_DIR="$root/.e2e"
  rm -rf "$OPENPOOL_E2E_DIR"
  echo "logs: $OPENPOOL_E2E_DIR"
fi

OPENPOOL_E2E=1 exec go test ./test/e2e -run 'TestOpenPool$' -count=1 -v -timeout 30m
