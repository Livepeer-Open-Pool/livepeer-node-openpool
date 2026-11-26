#!/usr/bin/env bash
# Runs a whole pool on this machine and takes one member from signing up to
# being paid: a Livepeer devnet, an unmodified livepeer/node on-chain behind
# HTTPS, the edge, Kafka, the pool service, the member agent with a real app
# and tunnel, and two customers paying with real tickets through a livepeer
# signer, one of them Livepeer's published gateway SDK. See
# test/e2e/openpool_test.go for what each step shows.
#
#   ./e2e.sh              run it
#   ./e2e.sh keep-logs    run it and keep every process's log in .e2e/
#
# And another run, of the files an operator deploys: deploy/region started
# with Docker Compose behind a real Traefik, with no chain, and a member's
# machine and a customer put through it. See test/e2e/region_test.go.
#
#   ./e2e.sh region              run it
#   ./e2e.sh region keep-logs    and keep the logs in .e2e/
#
# Needs Go, Docker with the compose plugin, uv (which fetches Python 3.12 and
# the gateway SDK), and network access to pull the devnet, Kafka, registry
# and echo images and the livepeer/node release NODE_VERSION names. Takes
# about three minutes once the images are here.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$root"

run='TestOpenPool$'
if [ "${1:-}" = "region" ]; then
  run='TestRegionFiles$'
  shift
fi
if [ "${1:-}" = "keep-logs" ]; then
  export OPENPOOL_E2E_DIR="$root/.e2e"
  rm -rf "$OPENPOOL_E2E_DIR"
  echo "logs: $OPENPOOL_E2E_DIR"
fi

OPENPOOL_E2E=1 OPENPOOL_E2E_REGION=1 exec go test ./test/e2e -run "$run" -count=1 -v -timeout 30m
