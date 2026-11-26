# Open Pool's architecture, before and after livepeer/node

**Status, 2026-11-26:** "before" is what runs in production. "After" is designed and not built; the build order is in [MIGRATION-PLAN.md](../MIGRATION-PLAN.md).\
**Reader:** anyone who knows the pool as it is and needs to know what moves, what stays and why.

## In short

Today one program, a go-livepeer orchestrator with pool features added to it, does two jobs. It is a Livepeer orchestrator: it advertises apps, takes payment, opens sessions and redeems tickets. And it is the pool's front door: it holds members' tunnels, asks the pool service who may join, hides runners that are not yet trusted and reports what each one earned.

go-livepeer is deprecated. Its replacement, livepeer/node, does the first job and none of the second. So the two jobs are separated:

- **livepeer/node, unmodified,** is the orchestrator.
- **`openpool-edge`, new and Open Pool's own,** is the front door.

Everything else stays where it is: the pool service, its database and payouts, the three sites, the member agent, the tunnel command on members' machines, Kafka and Traefik.

## Before

```text
 gateways ───────────┐
                     ▼
   Traefik: TCP, TLS passed through (the orchestrator's self-signed certificate)
                     ▼
 ┌────────────────────────────────────────────┐  admit webhook   ┌──────────────┐
 │ orchestrator: go-livepeer fork, pool mode   │ ───────────────▶ │              │
 │                                             │ ── Kafka ──────▶ │              │
 │  payments · sessions · discovery · redeems  │                  │ pool service │
 │  tunnels · admission · states · prices      │ ◀── CLI port ─── │              │
 │  probes · /pool/{app} · events              │ ◀── probes ───── │              │
 └────────────────────────────────────────────┘                  └──────────────┘
                     ▲
 members' tunnels ───┘   same name, same port
```

## After

```text
 gateways ───────────┐                        members' tunnels ───┐
                     ▼                                            ▼
   Traefik: HTTPS ends here, with a certificate from its resolver
        everything else │                         │ /runners/…
                        ▼                         ▼
 ┌──────────────────────────┐  heartbeat  ┌──────────────────────────┐ admit webhook  ┌──────────────┐
 │ livepeer orchestrator     │ ◀────────── │ openpool-edge             │ ─────────────▶ │              │
 │ stock livepeer/node       │             │                           │ ── Kafka ────▶ │              │
 │                           │  requests   │  tunnels · admission      │                │ pool service │
 │  payments · sessions      │ ──────────▶ │  states · prices          │ ◀─ admin port ─│              │
 │  discovery · redeems      │             │  probes · metering        │ ◀─ probes ──── │              │
 └────────────┬─────────────┘             └──────────────────────────┘                └──────┬───────┘
              │ redeems winning tickets from                                                  │ reads what that
              ▼ the region's redemption wallet                                                ▼ wallet redeemed
                                     Arbitrum: TicketBroker
```

## Who does what

| Job | Before | After |
| --- | --- | --- |
| Advertise apps to gateways (`/discovery`) | fork orchestrator | livepeer/node |
| Take payment, open and close sessions | fork orchestrator | livepeer/node |
| Redeem winning tickets | fork orchestrator, from an account it shares with another node | livepeer/node, from a wallet of this region's own |
| End TLS | fork orchestrator, self-signed | Traefik, with a certificate an authority signed |
| Hold members' tunnels | fork orchestrator | edge |
| Ask the pool service whether a runner may join | fork orchestrator | edge |
| Keep a runner hidden until tested, and hide it again when suspended | fork orchestrator (a state on the runner) | edge (whether it tells the node about the runner) |
| Set the price of an app | fork orchestrator (a table the pool service sends) | edge (the price it registers the runner with, from the same table) |
| Run a test request on one runner without payment | fork orchestrator (a probe session) | edge (straight down the tunnel) |
| Choose a runner for a customer who asked for an app | fork orchestrator (`/pool/{app}`) | the gateway, from the runners discovery lists |
| Say what each session earned | fork orchestrator (each debit) | edge (each session's time, at the node's price) |
| Say what the node redeemed | fork orchestrator (an event) | the chain (TicketBroker's log), read by the pool service |
| Say which round it is | fork orchestrator (CLI port) | edge, from the node's metrics |
| Members, machines, assignments, credentials, tests, earnings, payouts, emails, the API | pool service | pool service |
| Keep a member's machine running what it was assigned | member agent | member agent |
| Carry requests to a member's app | `livepeer_runner_tunnel` | `livepeer_runner_tunnel` |

## The edge's two faces

**Towards the node, the edge is one runner.** It registers with the node's bootstrap secret, over the inner network, and sends a heartbeat every few seconds listing its apps. Each app in that list is one of the pool's active runners:

| Field the node is given | Value |
| --- | --- |
| `id` | the pool's runner id, so a runner's public address is still `/apps/<runner id>/…` |
| `app`, `mode`, `version`, `capacity`, `metadata` | as the member's runner registered them |
| `price_info` | the catalog's price for the app |
| `runner_url` | the edge's own inner address for that runner's tunnel |

A runner on probation or suspended is simply not in the list. livepeer/node already treats an app that drops out of a heartbeat as draining: no new sessions, the running ones finish. That is what "suspended" has always meant here.

**Towards the pool service, the edge is the orchestrator it has always talked to.** The four channels in [live-runner-pool.md](live-runner-pool.md) keep their shape:

| Channel | What it carries | Change for the pool service |
| --- | --- | --- |
| Admission webhook | `POST /v1/orchestrator/admit`, the credential and the runner's description | none |
| Administrative endpoints | `GET /liveRunner/runners`, `POST /liveRunner/setState`, `/evict`, `/prices`, `GET /currentRound` | the address they are at |
| Probe | a request for one named runner, with the pool secret | the address it is sent to |
| Kafka | `live_runner_registered`, `…_state_changed`, `…_removed`, `…_session_reserved`, `…_session_released`, `…_requests_refused` | fees arrive as each session's total, which the ledger already settles from; redeemed tickets no longer arrive here |

**Towards members' machines, the edge is where the tunnel connects.** `POST /runners/heartbeat` with the machine's credential, then `GET /runners/{runner_id}/tunnel`, as described in [tunnel.md](tunnel.md). Same routes, same name. Traefik sends those paths to the edge and everything else to the node, so the node's own registration route cannot be reached from outside.

## Four things that happen, before and after

### A member's machine joins

| | Before | After |
| --- | --- | --- |
| 1 | The agent starts the app and the tunnel command. | The same. |
| 2 | The tunnel registers with the orchestrator, presenting the machine's credential. | The tunnel registers with the edge, at the same address. |
| 3 | The orchestrator asks the pool service, which admits the runner on probation. | The edge asks the pool service, which admits the runner on probation. |
| 4 | The orchestrator holds the runner, hidden. | The edge holds the tunnel and tells the node nothing. |
| 5 | The pool service probes it through the orchestrator. | The pool service probes it through the edge. |
| 6 | It passes; the pool service sets it active; the orchestrator lists it. | It passes; the pool service sets it active; the edge adds it to its next heartbeat and the node lists it. |

### A customer's paid request

| | Before | After |
| --- | --- | --- |
| 1 | The gateway's signer reads `/discovery`. | The same, and it now trusts the certificate. |
| 2 | The gateway calls the runner's address, or the app's at `/pool/{app}`. | The gateway calls the runner's address. |
| 3 | The orchestrator answers with a payment challenge; the gateway pays with tickets from its signer. | The node does. |
| 4 | The orchestrator opens a session and sends the request down the tunnel. | The node opens a session and sends the request to the edge, which sends it down the tunnel. |
| 5 | The answer streams back the same way. | The same, through one more hop on the same host. |
| 6 | The orchestrator debits the session and reports each debit. | The node debits the session. The edge, which saw it start and end, reports its seconds at the node's price. |

### A runner is suspended

| | Before | After |
| --- | --- | --- |
| 1 | The pool service calls `setState suspended`. | The same call, to the edge. |
| 2 | The orchestrator stops listing the runner and refuses new sessions on it. | The edge leaves the runner out of its next heartbeat; the node stops listing it and refuses new sessions. |
| 3 | Sessions already running finish. | The same. |

### Money

| | Before | After |
| --- | --- | --- |
| Fees per member | Summed from the orchestrator's debit events. | Summed from the edge's session events. |
| The pot | The orchestrator's "ticket redeemed" events. | What TicketBroker paid the orchestrator (its `WinningTicketTransfer` logs) in transactions the region's redemption wallet sent, read from finalized blocks. A window closes once the chain has been read past its last round. |
| The split | `pot × (1 − commission) × member's fees ÷ all fees` | The same. |
| Paying it out | The pool service, from the region's payout wallet. | The same. |

## What each party notices

**A gateway** that finds runners through `livepeer signer`: the orchestrator's certificate is now one it can check, and nothing else. This is run, not supposed: `./e2e.sh` has Livepeer's published gateway SDK (`livepeer-gateway` 1.0.0), told only its signer's address and the app's name, find the member's runner, pay and be answered, with certificate checking on. The `/pool/{app}` addresses and the `apps` list in discovery are gone; a gateway that used them picks from the runners instead.

**A member:** nothing to do. The agent fetches a new compose file naming a new tunnel image, as it does for any change. Their runners are away for about a minute at the swap and come back through a test.

**The operator:**

- One more container per region (the edge), and the orchestrator is configured by a TOML file with secrets as files.
- One more wallet per region: the node's redemption wallet, holding only ETH for gas. A pool with three regions has three redemption wallets and three payout wallets.
- Ticket face value and winning probability are chosen by the operator; go-livepeer worked them out.
- Upgrading the orchestrator is changing a tag. There is no fork to rebase.
- The admin site no longer offers a price per 720p, which livepeer/node refuses.

## What is given up

1. **Fees are measured, not debited.** The edge times each session; the node does the charging, in whole seconds between its own accounting ticks. Customers pay what the node charges. What the edge measures decides only how a window's pot is split, and every member is measured the same way. The node's own count of billed seconds per runner is in its metrics, to compare against. [edge.md](edge.md#sessions-and-events) has the detail.
2. **A probe does not pass through the orchestrator.** For an app that is a plain HTTP server the runner cannot tell a probe from work, which is the point of a probe. An app that calls back to the orchestrator during a session would see that call fail on a probe. No app in the catalog does.
3. **One more hop** for every request, on the same host.
4. **512 runners per edge,** livepeer/node's limit on the apps one runner registers. A larger region runs a second edge.
5. **Nobody in the region starts the protocol's rounds.** The fork's orchestrator did; livepeer/node does not, and relies on someone on the network doing it, as someone always has. While a round is not started the node holds its winning tickets and redeems them afterwards. A redemption already sent in the block or two when a round turns over is refused by TicketBroker, and the node takes a refused redemption as final: that ticket is lost. The fork lost the same ticket the same way. `livepeer orchestrator redemptions` lists any such ticket as `reverted`. On Arbitrum One this is a small exposure today: of the thirty rounds up to 2026-11-26, seven different accounts started one or more, each within two L1 blocks (about 24 seconds) of the round beginning, in a round of 6,377 L1 blocks (about 21 hours). Those accounts may be go-livepeer nodes, which Livepeer has retired, so it is worth a look now and then: `livepeer chain round get` says whether the current round is started, and `livepeer chain round initialize --submit` starts it, from any account with gas.

## When something stops

| What stops | Before | After |
| --- | --- | --- |
| The orchestrator | Every tunnel drops and every runner is forgotten; each registers again and is asked about again. Sessions end. | Tunnels stay up. Sessions end. The edge registers again when the node is back and lists the runners that were active. |
| The edge | (no such piece) | Every tunnel drops; the node drops the edge's apps when its heartbeats stop. Runners register again and are tested again. For up to ten seconds after it starts the edge has no price table, which the pool service sends that often, and turns runners away as running an app it does not offer; their tunnel commands try again. |
| The pool service | New registrations are refused until it is back; running work goes on; events wait in Kafka. | The same. |
| Kafka | Events are dropped and written to the orchestrator's log. | Events are dropped and written to the edge's log. |

## Where the code is

| Piece | Before | After |
| --- | --- | --- |
| Orchestrator | the fork, `go-livepeer-openpool` | `livepeer/node`, by release |
| Pool service, agent, sites | the fork, under `pool/` | this repository's root |
| Tunnel command | the fork, `cmd/livepeer_runner_tunnel`, `ai/runner/tunnel*` | this repository, `cmd/livepeer_runner_tunnel`, `internal/tunnel*` |
| Edge | (in the orchestrator) | this repository, `cmd/openpool-edge` and `internal/edge`; [what is built so far](edge.md) |
