# Open Pool: moving from the go-livepeer fork to livepeer/node

**Status:** this document holds the decisions and the design. Where the work stands is in beads, not here: `bd ready`, `bd list --status in_progress`, `bd dep tree openpool-6hk.15`.\
**Companion:** [docs/architecture.md](docs/architecture.md) sets the arrangement before and after side by side.\
**Reviewed:** the fork `go-livepeer-openpool` at `96825c52` (v0.9.3 plus 41 commits), `livepeer/node` at `f5c46d3` (v1.0.10), and the live region on `gpu-eu-central` (`/opt/openpool`).\
**Reader:** Mike, deciding and then running the migration; later, whoever builds it.

## Decisions

| Topic | Decision | Decided |
| --- | --- | --- |
| Fork policy | Run unmodified `livepeer/node` releases. Everything pool-specific lives in Open Pool's own code. | 2026-11-26 |
| Gateways | A clean break: one documented change, one outage, no period where both work. | 2026-11-26 |
| Cutover | Replace in place, in one window. No side-by-side stage on the host. | 2026-11-26 |
| Pot | Read from the chain. Each region's node has a redemption wallet of its own, as each region already has a payout wallet of its own. | 2026-11-26 |
| Gateways' signer | They already pay through `livepeer signer`, so the swap asks no signer change of them. | 2026-11-26 |
| Tunnel name | Stays `livepeer_runner_tunnel`: the compose generator and the agent's allowlist are untouched. | 2026-11-26 |
| How gateways find runners | Through the signer's `/discover-orchestrators`, so the addresses they use keep their shape. | 2026-11-26 |
| Repository and images | `Livepeer-Open-Pool/livepeer-node-openpool`; images keep their `tztcloud/` names. | 2026-11-26 |
| Fees and probes | Fees measured by the edge, and probes that do not pass through the node, are accepted. | 2026-11-26 |
| Ticket parameters | Chosen shortly before the swap, from the gateways' deposits and what a redemption then costs. | deferred |
| Transcoding | Not handled. The other go-livepeer containers on the host stay as they are. | 2026-11-26 |

## Where things stand

The fork adds "pool mode" to the go-livepeer orchestrator (about 3,000 lines outside tests) and carries the pool service, the member agent and the three sites in `pool/`, a Go module that shares no code with go-livepeer.

On `gpu-eu-central` one region has run since 2026-10-03: Redpanda, the fork's orchestrator and the pool service in one compose project, the three sites in another, all behind Traefik. One member (the operator's own machine) serves four single-shot apps on three runners. All-time: 3,526 sessions and about 3.3e11 wei in fees. The one closed window in the log had a pot of 0.

Found on the host, each of which the migration touches:

| Finding | Why it matters |
| --- | --- |
| The pool node signs with `0x52cf…5954` and redeems for `0x5263…b077`. `cn-eu-central`, the compute-node.xyz transcoding orchestrator, redeems for the same `0x5263…b077`, and `TODO.md` says the key was copied from that node. | Two nodes send from one account, and the chain cannot tell their redemptions apart. See [the pot](#the-pot). |
| The orchestrator logs about 360 TLS handshake failures an hour, "bad certificate", arriving through Traefik. | Some client refuses the self-signed certificate. I did not find which. The new stack serves a certificate an authority signed. |
| `/currentRound` times out several times a day because the Arbitrum RPC answers with errors. | `livepeer/node` is stricter than go-livepeer about a stale chain: it stops being ready. Fix the RPC before the swap. |
| The Arbitrum RPC address, which contains a key, is in `.env`. | In `livepeer/node` it is a secret file. |
| `open-pool.com` and `app.open-pool.com` serve a Git LFS pointer, a few lines of text, where their icons should be. The image build cloned without LFS, and the fork keeps every PNG in LFS. The pool service's sample picture for tests is embedded the same way. | Fixed in this repository, which keeps its five small PNGs as ordinary files. The fix reaches production with the next images built here. |

## What livepeer/node has and lacks

| The fork's orchestrator | livepeer/node v1.0.10 |
| --- | --- |
| Sessions, proxying, tickets, discovery | Yes. It listens on plain HTTP; a reverse proxy ends TLS. |
| Redeems for an orchestrator that is another account | Yes: `OrchestratorAddress`. |
| A tunnel the runner opens | No. The node reaches a runner at its `runner_url`. |
| Admission webhook, a credential per machine, a member on each runner | No. One bootstrap secret registers any runner. |
| Prices set by the operator | The registrant names its price. |
| Probation, active, suspended; unpaid probes | No. An app left out of a heartbeat is drained, which is what suspended means. |
| Administrative endpoints and `/currentRound` on the CLI port | No CLI port. |
| `/pool/{app}/…`, one address per app | No. Discovery lists every runner; several may share an app name; the client chooses. |
| Events to Kafka | Not from the orchestrator. Prometheus metrics, some per app registration. |
| Price per 720p | Refused: hour or fixed only. |

## The design: one adapter beside a stock node

A new service, `openpool-edge`, in Open Pool's own module. To the node it is one ordinary dynamic runner that registers many apps. To the pool service it is what the fork's orchestrator is today: it calls the admission webhook, answers the same administrative endpoints, takes probes, and writes the same events to Kafka.

```text
gateways ──▶ Traefik (certificate from the resolver) ──▶ livepeer orchestrator (stock)
                    │                                          │ runner_url, inner network
members' tunnels ───┴──▶ /runners/… ──▶ openpool-edge ◀────────┘
                                          │  ▲
                 admit webhook, events ───┘  └─── runners, setState, evict, prices, probes
                                        pool service (as today)
```

| Pool behaviour | Today, in the fork | With the edge |
| --- | --- | --- |
| Tunnel | The orchestrator accepts it | The edge accepts it, on the same routes, so the tunnel command is unchanged. Its code needs only yamux and gorilla/websocket and moves out of the fork as it is. |
| Admission | Orchestrator calls the webhook | The edge calls the same webhook with the same body. |
| Probation | Registered, hidden | The edge holds the tunnel and does not register the runner with the node. |
| Active | Listed | The edge lists it in its heartbeat as an app whose `runner_url` is the edge's own address for that tunnel. The app's id is the pool's runner id. |
| Suspended | Hidden, sessions finish | Left out of the heartbeat; the node drains it. |
| Evict | Removed | The edge closes the tunnel and drops the app. |
| Price | A table on the orchestrator | The edge is the registrant, so it sends the catalog's price. |
| Probe | An unpaid session through the orchestrator | The edge sends the request down the tunnel itself, with the headers the node would add. |
| Runner list, set state, evict, prices, current round | CLI port | The same paths on the edge's inner port. The round comes from the node's `livepeer_chain_snapshot_round` metric. |
| Fees | Each debit, from the orchestrator | The edge sees every session start and end and reports the session's seconds (or its one fixed charge) at the node's price. The ledger already settles from a session's totals. |
| Requests refused | Counted by the orchestrator | From the node's reservation metrics. |
| App-level address | `/pool/{app}` | Gone. A gateway picks among the runners discovery lists for the app. |

Traefik routes `ORCH_HOST` by path: `/runners/…` to the edge, everything else to the node. The node's own registration route is then unreachable from outside, and the bootstrap secret never leaves the inner network.

### What does not change

The three sites. The pool service's API, database, tests, payout rule, batches and wallet. The member agent, its install command and the compose signing key, so no member installs again. Redpanda and the event format. Traefik, the hostnames, the secrets directory.

### What changes

| Piece | Change |
| --- | --- |
| Orchestrator container | `livepeer/node` with a TOML file instead of flags. |
| New container | `openpool-edge`. |
| Traefik, orchestrator host | An HTTP router with a real certificate replaces the TCP router that passed TLS through. |
| Tunnel image | Built from the new repository, verifying the certificate. It reaches machines through the agent, by itself. |
| Pool service | The pot from the chain; a separate address for probes; price per 720p no longer offered. |
| Redemption | A wallet of the pool node's own. |
| Repository | `pool/` becomes the root of a new repository, with its history. The fork is archived. |

### What this costs

1. **Fees are measured by the edge, not debited by the node.** They decide only how a window's pot is split, and every member is measured the same way. The node's own billed seconds per runner are in its metrics; the admin site can show both.
2. **A probe no longer passes through the orchestrator.** For plain HTTP apps, which is all four in the catalog, the runner cannot tell. A persistent app that calls back to the orchestrator during a session would see that call fail on a probe.
3. **Every customer byte crosses one more process** on the same host: node, edge, tunnel.
4. **One edge registers at most 512 runners** with a node, the node's limit per runner identity. A region beyond that runs a second edge identity.

## The pot

Decided: **each region's node has a redemption wallet of its own, and the pool service reads the pot from the chain.** An operator with three regions has three redemption wallets and three payout wallets; the regions still share nothing but the session secret.

The pool service already has an RPC connection and go-ethereum for payouts. It reads TicketBroker's `WinningTicketTransfer` logs for the orchestrator's address, keeps those whose transaction was sent by the pool node's wallet, and records each under its transaction hash and log index. That is one row in the existing `redemptions` table, with no change to its shape. It reads up to the finalized block and remembers where it stopped, in one new table of one row.

As built (`internal/ledger/chain.go`), with four things the first plan did not say:

- **The log read is the transfer, not `WinningTicketRedeemed`.** TicketBroker writes both. The second carries the ticket's face value; the first carries what was actually moved, which is less when the customer's deposit and reserve ran short. A pool must not pay out money the orchestrator did not get.
- **The round of a redemption comes from RoundsManager's `NewRound` logs**, read over the same blocks. TicketBroker redeems only in an initialized round, so the last `NewRound` before a redemption names its round, and no archive node is needed. This is the same round the node reports (its last initialized round).
- **A window waits for the chain.** It is not closed until the chain has been read into the round after its last, so its pot is complete. On Arbitrum One the finalized block is about seventeen minutes behind the newest. An Ethereum node that stops answering therefore holds payouts back, and the service's log says so on every pass.
- **Reading starts at the finalized block the first time the service runs with a redemption wallet.** What was redeemed before that is not looked for.

A redemption reported both by an orchestrator's event and by the chain is counted once, by its transaction hash, whichever arrives first.

Why not read the node's database instead (`livepeer orchestrator redemptions` prints it as JSON): that file's layout is on its fifth migration at v1.0.10, and the pool would depend on each one. The chain's event does not change.

Why the wallet must be the node's own: today two nodes send from `0x52cf…5954`. `livepeer/node` allows a shared key and retries when another sender takes its nonce, but it saves the nonce of each transaction it prepares, so every collision is a transaction prepared again. More to the point, with a wallet of its own "sent by this wallet" is exactly "redeemed by the pool node". The wallet holds only ETH for gas.

## Build order

Each step is one or more beads under the epic `openpool-6hk`. The table says what a step is and when it is done; the beads say where it stands.

| Step | Work | Done when | Beads |
| --- | --- | --- | --- |
| 0 | New repository in `livepeer-node-openpool`: `pool/` with its history, the tunnel command and its two packages with go-livepeer's MIT notice, the contract and tunnel documents in `docs/`. | The module's tests pass with no go-livepeer checkout; committed and pushed. | `.1` |
| 1 | The edge, against an off-chain node: tunnels, admission, registration, states, the administrative endpoints, probes, events. | The contract test now in the fork's `server/ai_http_openpool_test.go` passes against a stock node and the edge: a member's runner is admitted, tested, goes active, is suspended, comes back, is evicted. | `.2` to `.7` |
| 2 | Money: an on-chain node on the devnet, `livepeer signer` as the customer's signer, fees from the edge, the pot from the chain. | `e2e.sh` ends as the fork's does: the member's address holds exactly the payout. | `.8`, `.9` |
| 3 | One of your gateways' real clients against that harness. | It discovers the app, pays and gets its answer. This is what proves the wire format, which I have not verified beyond the harness's own customer already sending `Livepeer-Payer-Address` and calling `/generate-live-payment`. | `.10` |
| 4 | Deployment files: the region's compose with node and edge, the node's TOML, `preflight.sh` extended, the documents as built, the gateway notice, the runbook below. | `preflight.sh` passes on the host with nothing started. | `.11`, `.12` |
| 5 | The swap. | See the runbook. | `.13`, `.14`, `.15`, `.22`, `openpool-6tv` |
| 6 | Afterwards: the old orchestrator drained and removed, the fork archived. | No container runs the fork's image. | `.16` |

Outside the epic: `openpool-iim` (the sites' icons) and `openpool-7pr` (a file permission on the host). The licence is MIT.

Step 2 as built (`./e2e.sh`, `test/e2e`). The devnet is Livepeer's own image of a private chain with the protocol on it, the one go-livepeer's tests use. Three things about it are the harness's to make up for, and none is true of Arbitrum One: its Ethereum node is older than the `finalized` block tag, so a proxy in the harness answers that tag with the latest block; nobody starts its rounds, so the harness does; and its contracts are older than some of what `livepeer chain orchestrator register` reads, so the harness registers the orchestrator by calling the contracts. The node, the signer, the edge and the pool service run as they would in production, the node with a redemption wallet that is not the orchestrator's account. What the run found is in two places: the edge now gets its price table back within ten seconds of starting, not a minute; and a redemption sent as a round turns over is lost, which is [given up](docs/architecture.md#what-is-given-up) knowingly and followed up in `openpool-6hk.22`.

Step 3 as built. You asked that I run a test gateway rather than wait for one of yours, so `./e2e.sh` has two customers. One is written out in the test, request by request, to show the exchange. The other is Livepeer's published gateway SDK (`livepeer-gateway` 1.0.0 from PyPI, `test/e2e/gateway_client.py`), given its signer's address and the app's name and nothing else: it finds the member's runner through the signer's `/discover-orchestrators`, pays and is answered. The node is behind HTTPS in that run and every certificate is checked. What it does not show is one of your own gateways; if one of them does more than the SDK does, that is still worth a run against `./e2e.sh keep-logs`.

Step 4 as built (`deploy/`). The node is told everything by flags in the compose file, from `.env`, so there is no TOML file to keep in step with it. Traefik has three HTTP routers with the resolver's certificate: the pool service's name, `/runners/` of the orchestrator's name to the edge, and the rest of it to the node; the TCP router that passed TLS through is gone. The node's metrics port and the edge's two inner ports are bound to fixed addresses on the inner network. Two checks of the files, both run:

- `./e2e.sh region` starts them behind a real Traefik with no chain and puts a member's machine and a customer through them. It found that the node wants its `unsafe@` prefix for the inner address too, and a mistake of mine in the off-chain variant.
- The node from these files was started on Arbitrum One with a wallet holding nothing and some active orchestrator's address: it came up ready, with the key file owned and closed as the node requires.

`preflight.sh` now also asks the Ethereum node what the region will ask it, checks who owns the node's key and that the bootstrap secret has no newline, and refuses another container holding the redemption wallet's key. It has been run on my machine against Arbitrum One. **It has not been run on `gpu-eu-central`:** that needs the files copied there, which is yours to allow, and it cannot pass until the redemption wallet exists and the ticket's size is chosen (`openpool-6hk.14`, `.13`).

Building these files also changed the tunnel command: it now checks the orchestrator's certificate unless told not to, where the fork's skipped the check by default. A member's credential travels on that connection.

The edge is the only substantial new code. The tunnel's server side exists in the fork already (`ai/runner/live_runner_tunnel.go`, about 180 lines) and is ported, not written.

## Settings to get right

- **Secrets are read as exact bytes.** A password file ending in a newline no longer unlocks its key. A new wallet made with `livepeer chain account create` avoids the question for the keystore; the bootstrap secret is written without a newline.
- **Keystore and password must be readable by their owner only,** and the node runs as user 65532. Today's `chmod 644 secrets/*` fails the node's check. These two files get their own owner and mode.
- **Ticket face value and winning probability are yours to choose.** go-livepeer worked them out; the node does not. The face value must be well above the gas a redemption costs and no more than what your gateways' deposits cover. The larger it is, the less often a window has a pot at all.
- **`Listen` and `MetricsListen` need the `unsafe@` prefix** for any address but loopback, a fixed inner address included. The metrics port is bound to the node's inner address alone; the edge reads it.
- **`RunnerGrants`** names the inner network, or the node refuses to call the edge.
- **`ServiceURL`** is the public HTTPS address. `RunnerServiceURL` stays unset: members' apps reach the node from outside.
- **A node with a `ServiceURL` answers only requests for that host.** Traefik passes the host on, which is its default. The edge reaches the node on the inner network and is told the same address, `OPENPOOL_EDGE_NODE_PUBLIC_URL`, so that it asks for that host too. Left out, the node answers the edge `route not found`: no runner is registered and no price is read. The end-to-end run found this, and runs this way.

## The swap

Before the window:

1. Steps 0 to 4 are done and the images are pushed.
2. The redemption wallet exists, is funded and is backed up, and `./preflight.sh` passes on the host with the new files and nothing started.
3. The RPC is steady.
4. Gateways have the notice and the time.
5. `sqlite3 … ".backup"` of the pool service's database, and a copy of `openpool-compose.key`. A copy of the orchestrator's volume.
6. The previous `docker-compose.yml` and `.env` are kept beside the new ones.

In the window:

1. Pause the apps on the admin site, so no new work starts.
2. Look at the old orchestrator's queue of winning tickets. If it is empty, stop it. If not, leave it running as a service of its own, without Traefik labels, until it has redeemed them; its redemptions still arrive through Kafka and the new stack's come from the chain, from another wallet, so nothing is counted twice.
3. `docker compose pull && docker compose up -d --remove-orphans` with the new files and a `.env` written from the new `.env.example`: node, edge, the new pool service. Redpanda is untouched. `--remove-orphans` matters: the old orchestrator's container is no service of the new file, and while it runs its TCP router takes every connection to the orchestrator's name before the new routers see one. If it still has tickets to redeem (step 2), start it again afterwards under another name with no Traefik labels.
4. The pool service now names the new tunnel image. Within a minute each agent replaces its tunnels, which register with the edge, are tested and go active.
5. Check: `docker compose ps` all healthy; `docker compose logs edge | grep "registered with the node"`; `curl https://<ORCH_HOST>/discovery` without `-k`; one paid request from a test client (`test/e2e/gateway_client.py` with your signer is one); its session in the ledger.
6. Switch the gateways on.

To go back: start the previous compose file with the previous `.env`. The old orchestrator's volume was not touched; the agents follow the tunnel image back. For this to work the new pool service may only add to the database, never change what the old one reads. If that cannot be kept, going back also means restoring the backup.

## What gateways are told

To be written in step 4. Checked in step 3 with Livepeer's gateway SDK: a gateway that is given its signer's address and the app's name needs nothing changed. The gateways already pay through `livepeer signer` and find runners through its `/discover-orchestrators`, so the notice is short:

1. From the stated time, `orch-eu-central.open-pool.com` serves a certificate an authority signed. Anything that was told to skip certificate checking for it no longer needs to.
2. Sessions open at the time of the swap end.
3. For anyone who called them directly: `/pool/{app}/…` and the `apps` list in discovery are gone. Take the runners discovery lists for the app's name.
4. The signer's `Orchestrators` (or its discovery webhook) names `https://orch-eu-central.open-pool.com`, and its price limits (`MaxHourlyPrice`, `MaxFixedPrice`) and ticket limits (`MaxTicketEV`, `MaxBatchEV`) must admit the pool's prices and the ticket size chosen in `openpool-6hk.13`. The run sets the two ticket limits to the ticket's size; what a signer does with a smaller limit is livepeer/node's documented behaviour and was not tried here.

## Not in this plan

- The other go-livepeer containers on the host (`cn-eu-central`, `orch-xode-eu-central`, `orch-speedy-eu-central` and their transcoders). `livepeer/node` does not transcode.
- Live-video apps through the edge. The catalog has none; the edge is built for plain HTTP, single-shot and persistent, and video is checked when an app needs it.
- Removing Kafka. With the edge beside the pool service it could go, later.
- Proposing an admission webhook and accounting events to `livepeer/node`. If they are ever accepted the edge gets smaller; nothing here waits for them.

## Open questions

Each is a bead, so that it is not lost here:

1. **Ticket face value and winning probability** (`openpool-6hk.13`): deferred to shortly before the swap.
2. **A licence for this repository** (`openpool-jy6`).
3. **The Go module's name** is still `github.com/Livepeer-Open-Pool/pool`, as it was in the fork. Nothing imports it from outside, so it works as it is. No bead: nothing is planned.
