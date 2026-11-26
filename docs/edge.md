# The edge

`openpool-edge` is what members' machines connect to in a region whose orchestrator is an unmodified livepeer/node. Why it exists and where it sits is in [architecture.md](architecture.md); what it must offer the pool service is in [live-runner-pool.md](live-runner-pool.md).

## What is built

| Part | State |
| --- | --- |
| Members' tunnels: the heartbeat, unregister and tunnel routes the tunnel command has always used | built |
| Admission: every registration is decided by the pool service's webhook, and fails closed | built |
| What a runner was admitted as is frozen; a member's runner limit; expiry when heartbeats stop | built |
| An address per runner that sends requests down its tunnel, for the node to call | built |
| The price table, and "app not offered" | built in the registry; nothing sets it over HTTP yet |
| Registering active runners with livepeer/node | not yet |
| The administrative endpoints the pool service calls: runners, state, evict, prices, round | not yet |
| Probes | not yet |
| Sessions measured and events written to Kafka | not yet |

Until the administrative endpoints exist nothing can give the running binary a price table, so it refuses every registration with `app not offered`. It is not deployable yet; the tests in `internal/edge` drive it with the real tunnel client.

## Two listeners

| Listener | Serves | Who may reach it |
| --- | --- | --- |
| `OPENPOOL_EDGE_LISTEN` | `POST /runners/heartbeat`, `POST /runners/{runner_id}/unregister`, `GET /runners/{runner_id}/tunnel` | Members' machines, through the reverse proxy |
| `OPENPOOL_EDGE_RUNNER_LISTEN` | `/r/{runner_id}/…`, sent down that runner's tunnel as `/…` | The node, and nothing else |

The second must not be reachable from outside. Whoever can call it reaches members' apps without paying. A request sent to a runner never carries `Livepeer-Payment`, `Livepeer-Segment` or `Livepeer-Probe-Secret`: the first two would let a runner tell a test from paid work by their absence, and the third is the secret the pool service tests with.

## Settings

From `OPENPOOL_EDGE_*` environment variables. Any of them can be given as `<NAME>_FILE`, naming a file that holds the value.

| Variable | Required | Default | Meaning |
| --- | --- | --- | --- |
| `OPENPOOL_EDGE_LISTEN` | | `127.0.0.1:8945` | Where members' machines reach the edge |
| `OPENPOOL_EDGE_RUNNER_LISTEN` | | `127.0.0.1:8946` | Where the node reaches runners through the edge |
| `OPENPOOL_EDGE_PUBLIC_URL` | yes | | The address members' machines are given for the edge |
| `OPENPOOL_EDGE_ADMIT_URL` | yes | | The pool service's admission webhook, `…/v1/orchestrator/admit` |
| `OPENPOOL_EDGE_POOL_SECRET` | yes | | The secret the edge and the pool service share: `OPENPOOL_POOL_SECRET` there |
| `OPENPOOL_EDGE_ADMIT_TIMEOUT` | | `5s` | How long the webhook may take before the registration is refused |
| `OPENPOOL_EDGE_ORCH_ADDRESS` | | | The orchestrator's on-chain address, which the pool service is told with each registration |
| `OPENPOOL_EDGE_HEARTBEAT_INTERVAL` | | `5s` | How often a runner is told to send a heartbeat |
| `OPENPOOL_EDGE_HEARTBEAT_TTL` | | `20s` | How long after its last heartbeat a runner is removed |

## What it does when things go wrong

| Situation | The edge |
| --- | --- |
| The pool service does not answer, answers with an error, or answers something that is not a decision | refuses the registration with `503 admission unavailable`; the tunnel command tries again |
| The pool service denies | refuses with `403` and the reason, which the member's own log then shows |
| A runner's tunnel drops | keeps the registration while heartbeats arrive; requests to the runner get `502` until it reconnects, under the same id |
| A runner stops sending heartbeats | removes it after the TTL and closes its tunnel |
| The edge restarts | holds nothing afterwards: each tunnel command finds its registration gone and registers again, and the pool service is asked again |
