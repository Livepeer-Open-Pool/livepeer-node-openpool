# The edge

`openpool-edge` is what members' machines connect to in a region whose orchestrator is an unmodified livepeer/node. Why it exists and where it sits is in [architecture.md](architecture.md); what it must offer the pool service is in [live-runner-pool.md](live-runner-pool.md).

## What is built

| Part | State |
| --- | --- |
| Members' tunnels: the heartbeat, unregister and tunnel routes the tunnel command has always used | built |
| Admission: every registration is decided by the pool service's webhook, and fails closed | built |
| What a runner was admitted as is frozen; a member's runner limit; expiry when heartbeats stop | built |
| An address per runner that sends requests down its tunnel, for the node to call | built |
| Registering active runners with livepeer/node, and withdrawing the others | built, and tested beside the real node |
| The price table, and "app not offered" | built |
| The administrative endpoints the pool service calls: runners, state, evict, prices, round | built, and tested with the pool service's own client |
| Probes: the pool service's unpaid tests of one runner | built, and tested with the pool service's own prober |
| Sessions measured and events written to Kafka | not yet |

Without events nothing a runner earns is recorded, so it is not deployable yet. The tests in `internal/edge` drive it with the real tunnel client and the pool service's own client, and `make node-check` runs it beside the livepeer/node release that `NODE_VERSION` names.

## How the node sees it

To livepeer/node the edge is one runner that registers many apps. It registers with the node's bootstrap secret and sends a heartbeat on the node's interval, and at once when anything changes. Each **active** runner of the pool is one app in that heartbeat:

| Field | Value |
| --- | --- |
| `id` | the pool's runner id, so the runner's public address is `<node>/apps/<runner id>/app` |
| `runner_url` | `OPENPOOL_EDGE_RUNNER_URL/r/<runner id>` |
| `app`, `mode`, `version`, `metadata`, `gpu`, `capacity` | as the runner registered them |
| `price_info` | the price table's entry for the app |
| `status` | `ready` when the runner says so and its tunnel is connected, otherwise `unavailable` |

| The runner is | The node is told | So the node |
| --- | --- | --- |
| on probation | nothing | does not know it exists: a customer gets `404` |
| active and ready | the app, `ready` | advertises it in `/discovery` and sends it work |
| active, tunnel down or app unhealthy | the app, `unavailable` | keeps it registered and does not advertise it |
| suspended | nothing, from the next heartbeat | drains it: no new sessions, and the running ones finish |

The node's answer lists each app's sessions. That list, and not what a runner says about itself, is what the edge reports as the runner's sessions. A suspended runner the node no longer lists has finished draining.

One entry the node refuses gets the whole heartbeat refused, and with it every member's runner. So the edge lets in nothing the node would refuse: a capacity above 10,000, negative GPU memory, a price that is not a positive amount of USD per hour or per request, or `proxy`, which pool runners cannot use.

One edge registers at most 512 runners with a node, the node's limit on one runner's apps. Beyond that the rest are not offered, and the edge says so in its log.

### What the node needs

In its TOML:

```toml
BootstrapSecretFile = "/run/secrets/bootstrap_secret"
RunnerGrants = ["<the edge's address or network>"]
```

`RunnerGrants` is what lets the node call an address that is not public. The bootstrap secret file must not end in a newline: the node reads its exact bytes, and the edge trims what it reads. Make it with `openssl rand -hex 32 | tr -d '\n'`.

## Three listeners

| Listener | Serves | Who may reach it |
| --- | --- | --- |
| `OPENPOOL_EDGE_LISTEN` | `POST /runners/heartbeat`, `POST /runners/{runner_id}/unregister`, `GET /runners/{runner_id}/tunnel` | Members' machines, through the reverse proxy |
| `OPENPOOL_EDGE_RUNNER_LISTEN` | `/r/{runner_id}/…`, sent down that runner's tunnel as `/…` | The node, and nothing else |
| `OPENPOOL_EDGE_ADMIN_LISTEN` | `GET /liveRunner/runners`, `POST /liveRunner/setState`, `POST /liveRunner/evict`, `POST /liveRunner/prices`, `GET /currentRound`, and the probes under `/apps/{runner_id}/…` | The pool service, and nothing else |

Neither of the last two may be reachable from outside. Whoever can call the second reaches members' apps without paying. Whoever can call the third can make any runner active, evict any member and set any price: its endpoints carry no authentication, as the fork's CLI port did not, and are what the pool service's `OPENPOOL_ORCHESTRATOR_CLI_URL` now points at.

The round comes from the node's own metrics (`livepeer_chain_snapshot_round`), so the edge needs no chain connection of its own. A region with no chain has no round, and `/currentRound` says so with `503`.

The price table is replaced whole, or not at all: one price the node would refuse (a price per 720p, for instance) is answered `400` and the table stays as it was. A request sent to a runner never carries `Livepeer-Payment`, `Livepeer-Segment` or `Livepeer-Probe-Secret`: the first two would let a runner tell a test from paid work by their absence, and the third is the secret the pool service tests with.

## Probes

A probe is how the pool service tests a runner: a request, or a session, on one named runner in any state, that nobody pays for. The pool service's `OPENPOOL_ORCHESTRATOR_PROBE_URL` points at the edge's third listener.

| Route | Does |
| --- | --- |
| `* /apps/{runner_id}/app/…` with `Livepeer-Probe-Secret` | one request, sent down the runner's tunnel |
| `POST /apps/{runner_id}/session` with `Livepeer-Probe-Secret` | opens a session and returns its `session_id` |
| `* /apps/{runner_id}/session/{session_id}/app/…` | a request inside that session; the session's id is what admits it |
| `POST /apps/{runner_id}/session/{session_id}/stop` | ends it |

With the fork a probe went through the orchestrator. livepeer/node has no unpaid path to a runner it does not advertise, so the edge sends a probe down the tunnel itself, dressed as the node dresses a customer's request: `Livepeer-Runner-Route`, `Livepeer-Session-Id`, `Livepeer-Session-Token` and `Livepeer-Session-Control` in the shapes the node uses, and none of the headers a runner must not see.

- A probe takes one of the runner's slots while it lasts. A runner with none free answers `503 no capacity`.
- A session nobody stops is released after ten minutes, so a pool service that dies in the middle of a test holds no capacity.
- Without the pool secret, or with a wrong one, the answer is `401`.

**What a runner could still notice.** The runner must not be able to tell a test from work, or it could behave only when tested. An app that is a plain HTTP server cannot. Two things differ, and an app would have to go looking for them: a call back to the address in `Livepeer-Session-Control` fails, because the node does not know a probe's session; and `X-Forwarded-For` is the pool service's address inside the region and not the reverse proxy's.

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
| `OPENPOOL_EDGE_NODE_URL` | yes | | livepeer/node's listener, on the network the edge shares with it |
| `OPENPOOL_EDGE_BOOTSTRAP_SECRET` | yes | | The node's bootstrap secret. It is sent only to `OPENPOOL_EDGE_NODE_URL` |
| `OPENPOOL_EDGE_RUNNER_URL` | yes | | `OPENPOOL_EDGE_RUNNER_LISTEN` as the node reaches it |
| `OPENPOOL_EDGE_NODE_METRICS_URL` | | | The node's `MetricsListen`, where the round is read. Leave empty with no chain |
| `OPENPOOL_EDGE_ADMIN_LISTEN` | | `127.0.0.1:8947` | Where the pool service drives the edge |
| `OPENPOOL_EDGE_ORCH_ADDRESS` | | | The orchestrator's on-chain address, which the pool service is told with each registration |
| `OPENPOOL_EDGE_HEARTBEAT_INTERVAL` | | `5s` | How often a member's runner is told to send a heartbeat |
| `OPENPOOL_EDGE_HEARTBEAT_TTL` | | `20s` | How long after its last heartbeat a member's runner is removed |

## What it does when things go wrong

| Situation | The edge |
| --- | --- |
| The pool service does not answer, answers with an error, or answers something that is not a decision | refuses the registration with `503 admission unavailable`; the tunnel command tries again |
| The pool service denies | refuses with `403` and the reason, which the member's own log then shows |
| A runner's tunnel drops | keeps the registration while heartbeats arrive, and tells the node the runner is unavailable; requests to it get `502` until it reconnects, under the same id |
| A runner stops sending heartbeats | removes it after the TTL, closes its tunnel, and leaves it out of the next heartbeat to the node |
| The node restarts, or lets the edge expire | registers with it again and lists the same runners; members' tunnels and registrations are untouched, and the pool service is not asked again |
| The node refuses a heartbeat, or does not answer | says so in its log and keeps trying; members' runners stay registered with the edge |
| The pool service evicts a runner or a member | closes the tunnels and forgets the registrations; a tunnel command that asks to join again is put to the pool service again, which is where a ban lives |
| The edge is stopped | unregisters from the node first, so the node stops sending work, then closes the tunnels |
| The edge restarts | holds nothing afterwards: each tunnel command finds its registration gone and registers again, and the pool service is asked again |
