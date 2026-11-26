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
| Sessions measured, and events written to Kafka | built, and tested with the pool service's own ledger and a real broker |
| Requests turned away for lack of capacity, as an event | not yet (`openpool-6hk.20`) |

Every part the pool service needs is there, and they have run together, twice over:

- `make node-check` starts the real pool service as a process beside the livepeer/node release that `NODE_VERSION` names and the edge, and takes a member from applying, through being tested, serving a customer's request and being suspended and reinstated, to a payout batch approved for them (`internal/edge/contract_test.go`). That run has no chain: the round and the price in wei are the test's, and the redeemed ticket is uploaded.
- `./e2e.sh` runs the edge as its own program beside the same node on a Livepeer devnet, with real payments and the node behind HTTPS as an operator runs it: a member's machine joins through the agent's real image, two customers find the app through a `livepeer signer` and pay the node with tickets, one of them Livepeer's published gateway SDK, the node redeems the tickets on the chain from its own wallet, the pool service reads that from the chain, and the member is paid (`test/e2e/openpool_test.go`).

What is left before a region can run on the edge is in [MIGRATION-PLAN.md](../MIGRATION-PLAN.md): the deployment files, and the swap.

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

## Sessions and events

What a member is paid depends on what their runners' sessions were worth. livepeer/node charges the customer and tells nobody what it charged, so the edge measures each session itself and reports it.

| A session on | Begins | Ends |
| --- | --- | --- |
| a single-shot runner | when the node sends the request | when the answer is finished |
| a persistent runner | when it is first seen: in a request, or in the node's list of the runner's sessions | when the node lists it no more |

Every request the node sends carries `Livepeer-Session-Id`, which is how the edge knows which session it belongs to. A session is worth its length at the price the node advertised for the runner when it began (wei per second), or one fixed price. However short: a request answered in a fraction of a millisecond is still work. The edge reads those prices from the node's own `/discovery`, so they are the operator's prices at the node's own exchange rate. With no chain the node advertises no price and a session is reported as worth nothing.

**This is a measurement, not the node's bill.** The node charges whole seconds between its own accounting ticks; the edge counts the time a session actually lasted. Customers pay what the node charges. What the edge reports decides only how a window's pot is split between members, and every member's sessions are measured the same way. The node's count of billed seconds for each runner is in its metrics (`livepeer_payment_billed_seconds_total`), to compare against.

The events, with the envelope and fields of [live-runner-pool.md](live-runner-pool.md), change 6:

| Event | When |
| --- | --- |
| `live_runner_registered` | a runner is admitted |
| `live_runner_state_changed` | the pool service moves it between states |
| `live_runner_removed` | it unregisters, expires or is evicted, with which |
| `live_runner_session_reserved` | a session begins; a probe's says `paid: false` |
| `live_runner_session_released` | a session ends, with its length and what it was worth |

Not written: an event for each debit, since only a session's totals are known and the ledger already settles from those; and `orchestrator_ticket_redeemed`, since the pool service reads redemptions from the chain.

- Every event carries the round it happened in, read from the node's metrics. Windows are counted in rounds, so an event with none could never be paid: before any round has been read events wait, and after that a failure to read one uses the last, a round being about a day long.
- One runner's events share a key and arrive in order.
- Raising an event never waits. Up to 4,096 wait to be published. One that does not fit, or that the broker does not take, is given up on, and **written whole to the log**, from where it can be uploaded to the pool service's `POST /v1/orchestrator/events`. Taking an event twice changes nothing.
- Without Kafka configured, events go to the log and nowhere else, and nothing a runner earns is recorded.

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
| `OPENPOOL_EDGE_NODE_PUBLIC_URL` | behind a reverse proxy | the node's listener | The node's `ServiceURL`: the address customers reach it at. A node that has one answers only requests for that host, so the edge asks for it in everything it sends to `OPENPOOL_EDGE_NODE_URL`, as the proxy does. Without it, behind a proxy, the node answers the edge `route not found`: no runner is registered with it and no price is read |
| `OPENPOOL_EDGE_BOOTSTRAP_SECRET` | yes | | The node's bootstrap secret. It is sent only to `OPENPOOL_EDGE_NODE_URL` |
| `OPENPOOL_EDGE_RUNNER_URL` | yes | | `OPENPOOL_EDGE_RUNNER_LISTEN` as the node reaches it |
| `OPENPOOL_EDGE_NODE_METRICS_URL` | | | The node's `MetricsListen`, where the round is read. Leave empty with no chain |
| `OPENPOOL_EDGE_ADMIN_LISTEN` | | `127.0.0.1:8947` | Where the pool service drives the edge |
| `OPENPOOL_EDGE_KAFKA_BROKERS` | | | Kafka brokers events are written to, comma-separated. Set together with the topic |
| `OPENPOOL_EDGE_KAFKA_TOPIC` | | | The region's topic: the pool service's `OPENPOOL_KAFKA_TOPIC` |
| `OPENPOOL_EDGE_KAFKA_USER`, `OPENPOOL_EDGE_KAFKA_PASSWORD` | | | Sign in to Kafka with SASL over TLS |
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
| Kafka is away | gives up on each event after a few attempts and writes it whole to the log; sessions and payments are not held up |
| The edge is stopped | publishes the events still waiting, unregisters from the node first, so the node stops sending work, then closes the tunnels |
| The edge restarts | holds nothing afterwards: each tunnel command finds its registration gone and registers again, and the pool service is asked again. Until the pool service next sends the price table, which it does every ten seconds, the edge offers no app and turns each registration away with `400`; the tunnel command tries again |
