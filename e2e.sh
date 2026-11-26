#!/usr/bin/env bash
# Runs a whole pool on this machine and takes one member from signing up to
# being paid.
#
# Not runnable yet in this repository. The run it started is
# test/e2e/openpool_test.go in the go-livepeer fork, which builds that
# fork's orchestrator; here the same run is to be built on livepeer/node
# (MIGRATION-PLAN.md, step 2). Until then, run it from the fork:
#
#   cd <go-livepeer-openpool> && pool/e2e.sh
set -euo pipefail
echo "e2e.sh: not ported to livepeer/node yet; see MIGRATION-PLAN.md, step 2. Run pool/e2e.sh in the go-livepeer fork meanwhile." >&2
exit 1
