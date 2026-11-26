# Open Pool

[![CI](https://github.com/Livepeer-Open-Pool/livepeer-node-openpool/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Livepeer-Open-Pool/livepeer-node-openpool/actions/workflows/ci.yml)
[![Go 1.27](https://img.shields.io/badge/Go-1.27-00ADD8?logo=go&logoColor=white)](go.mod)
[![TypeScript 5.9](https://img.shields.io/badge/TypeScript-5.9-3178C6?logo=typescript&logoColor=white)](web/README.md)
[![livepeer/node: tested with v1.0.10](https://img.shields.io/badge/livepeer%2Fnode-tested%20with%20v1.0.10-00EB88)](https://github.com/livepeer/node/releases/tag/v1.0.10)
[![Status: moving to livepeer/node](https://img.shields.io/badge/status-moving%20to%20livepeer%2Fnode-orange)](MIGRATION-PLAN.md)
[![Licence: MIT](https://img.shields.io/badge/licence-MIT-blue)](LICENSE)

**A public GPU pool for the [Livepeer](https://livepeer.org) network.** People with GPUs serve AI apps through a Livepeer orchestrator they do not own, and are paid on-chain for what their machines earned.

An orchestrator's operator decides who may join, which app each machine runs and what it costs. Open Pool does the rest: it takes applications, starts the apps on members' machines, tests each one before it gets real work and keeps testing it, records what each earned, and every seven rounds pays each member their share of what the orchestrator redeemed.

> [!IMPORTANT]
> **This repository is in the middle of a move.** It began as the `pool/` directory of a [fork of go-livepeer](https://github.com/Livepeer-Open-Pool/go-livepeer-openpool), whose orchestrator is what runs in production today. go-livepeer is deprecated. The pool is moving to an unmodified [livepeer/node](https://github.com/livepeer/node) with one new service of its own beside it, `openpool-edge`, which is being built: it holds members' tunnels, asks the pool service who may join, registers active runners with the node, takes the pool service's commands and tests, and reports what each session was worth. It has run beside the real pool service and the real node on a Livepeer devnet, with customers' tickets redeemed on the chain and a member paid from them, one of the customers being Livepeer's own gateway SDK (`./e2e.sh`). The files that deploy it are in [`deploy/`](deploy/README.md) and have been run on one machine behind a real Traefik (`./e2e.sh region`). None of it has run in production: there, the fork still does.
>
> - [docs/architecture.md](docs/architecture.md) sets the arrangement before and after side by side.
> - [MIGRATION-PLAN.md](MIGRATION-PLAN.md) has the decisions and the build order.
> - [DESIGN.md](DESIGN.md) still describes the arrangement with the fork where the two differ; [`deploy/`](deploy/README.md) is for livepeer/node.

## How it works

```mermaid
flowchart LR
  gateway["Gateway and its signer"] -->|"discover, pay, request"| orch
  subgraph region["One region"]
    orch["Livepeer orchestrator<br/>today: go-livepeer fork, pool mode<br/>next: livepeer/node + openpool-edge"]
    pool["Pool service<br/>members, tests, earnings, payouts"]
    orch -->|"may this runner join? · what happened"| pool
    pool -->|"states, prices, tests"| orch
  end
  subgraph machine["A member's machine"]
    agent["Agent"] -->|"starts and keeps running"| app["App container"]
    tunnel["Runner tunnel"] --> app
  end
  tunnel ---|"connection opened by the machine"| orch
  agent -->|"what should I run? · what is running"| pool
  sites["open-pool.com · app · admin"] -->|"browser calls the region's API"| pool
  pool -->|"pays members"| chain[("Arbitrum One")]
  orch -->|"redeems tickets"| chain
```

1. **A member applies** on the member site, signing in with the wallet they will be paid at. The operator approves them and assigns each of their machines an app.
2. **The member runs one command.** It starts the agent, which fetches a compose file the pool signed, checks it against its own allowlist, and starts the app with a tunnel beside it. The machine opens no ports.
3. **The runner is admitted on probation.** The pool tests it with a real request. A pass makes it active and visible to customers; repeated failures suspend it.
4. **Customers pay the orchestrator** with Livepeer tickets, by the hour or per request, at the price the operator set.
5. **Every seven rounds the window closes.** Each member is paid `pot × (1 − commission) × their fees ÷ all fees`, where the pot is what the orchestrator redeemed in that window.

The reasoning behind each of these is in [DESIGN.md](DESIGN.md).

## What is here

| Path | What it is |
| --- | --- |
| [`cmd/openpool`](cmd/openpool) | The pool service: one per region, beside one orchestrator. Members, machines, assignments, admission, tests, the ledger, payouts, the API the sites call. SQLite. |
| [`cmd/openpool-agent`](cmd/openpool-agent) | The member agent: keeps a machine running what the pool assigned it, from a signed compose file. |
| [`cmd/openpool-edge`](cmd/openpool-edge) | The edge: what members' machines connect to beside a livepeer/node. [Its settings and what it does](docs/edge.md). |
| [`cmd/livepeer_runner_tunnel`](cmd/livepeer_runner_tunnel) | The tunnel that runs beside each app and carries requests to it. [How it connects](docs/tunnel.md). |
| [`internal/`](internal) | The packages behind those three. `core` holds the pool's rules; `ledger` and `payouts` the money; `compose` what a machine is told to run. |
| [`web/`](web/README.md) | The three sites, a TypeScript workspace: public, member and admin. Plain files that call each region's pool service from the browser. |
| [`deploy/`](deploy/README.md) | Compose files for a region (livepeer/node, the edge, Kafka, the pool service) and for the sites, behind a Traefik you already run. |
| [`test/e2e`](test/e2e) | The whole pool run on one machine, with real payments on a devnet: `./e2e.sh`. |
| [`docs/`](docs) | The architecture before and after, the contract between the pool service and the orchestrator, the tunnel, the service's settings. |

## Build and test

You need:

| Tool | Version | For |
| --- | --- | --- |
| Go | 1.27 or later, with a C compiler | Everything in Go; the pool service uses SQLite through cgo |
| Node.js and pnpm | Node 24 or later, pnpm 10.33.2 | The sites |
| Chromium | The one Playwright installs | The sites' component tests |
| Docker, with Compose | | Building images; the tests that drive a real Docker daemon |
| uv | | Only `./e2e.sh`: it runs Livepeer's gateway SDK, which is Python |

```sh
make build        # openpool, openpool-agent, openpool-edge and livepeer_runner_tunnel, into ./bin
make go-check     # formatting, build, vet and tests
```

For the sites, once:

```sh
make web-deps
pnpm -C web/packages/ui exec playwright install --only-shell chromium
```

On a Linux machine that has never run a browser, add `--with-deps` to the second command. Then:

```sh
make web-check    # lint, typecheck and unit tests
make node-check   # the edge beside a real livepeer/node; downloads the release NODE_VERSION names, once
make check        # everything CI runs: go-check, node-check and web-check
```

`make node-check` includes the contract between the three services: the pool service run as a process, beside the real livepeer/node and the edge, taking one member from applying to an approved payout batch ([`internal/edge/contract_test.go`](internal/edge/contract_test.go)).

Three kinds of test are not in `make check`:

- **Against a real Docker daemon.** `OPENPOOL_DOCKER_TEST=1 go test ./internal/agent -run RealDocker`, and the agent's real image with `OPENPOOL_TEST_AGENT_IMAGE` and `OPENPOOL_TEST_TUNNEL_IMAGE` set for `go test ./internal/api -run AgentImageOnRealDocker`.
- **The sites in a browser against two real pool services.** `pnpm -C web e2e`; see [web/README.md](web/README.md).
- **A whole pool, from signing up to being paid.** `./e2e.sh` starts a Livepeer devnet, the livepeer/node release `NODE_VERSION` names (on-chain, unmodified, behind HTTPS), the edge, Kafka, the pool service, the agent's real image with an app and its tunnel, and a `livepeer signer` as the customers'. One member signs up, is tested, serves two paid requests and is paid on the chain. One of the two customers is Livepeer's published gateway SDK, used as a gateway would use it. It needs Docker and [uv](https://docs.astral.sh/uv/), and takes about three minutes; `./e2e.sh keep-logs` keeps every program's log in `.e2e/`. What each step shows is in [`test/e2e/openpool_test.go`](test/e2e/openpool_test.go).
- **The files an operator deploys.** `./e2e.sh region` starts [`deploy/region`](deploy/region/docker-compose.yml) with Docker Compose behind a real Traefik, with no chain, and puts a member's machine (an app and the tunnel image, checking the orchestrator's certificate) and a customer through it. It shows what the files say and no program checks: the node's flags, who reads which secret, where each service finds the others, what Traefik sends where. About two minutes; [`test/e2e/region_test.go`](test/e2e/region_test.go). `./e2e.sh region-chain` starts the same compose file on-chain on the devnet, with every service and the customer's signer in containers, and takes a paid request through to the member's payout: about five minutes.
- **The swap, rehearsed.** `./e2e.sh swap` starts the region as production runs it today, from the fork's images and the compose files on the host, moves it to `deploy/region` as [the runbook](docs/swap-runbook.md) says, and moves it back. About three minutes; it goes when the fork does.

## Run and deploy

- The pool service's settings, and the two images members' machines pull: [docs/pool-service.md](docs/pool-service.md).
- A region and the sites with Docker Compose: [deploy/README.md](deploy/README.md).
- The edge's settings: [docs/edge.md](docs/edge.md).
- Building and tagging the images: `./build-images.sh`, which pushes nothing and ends by listing the commands that would.

## Documents

| Read | To learn |
| --- | --- |
| [DESIGN.md](DESIGN.md) | What the pool does and why: every decision, the member agent, tests, earnings and payouts, the API. |
| [docs/architecture.md](docs/architecture.md) | What changes with livepeer/node and what stays, flow by flow. |
| [MIGRATION-PLAN.md](MIGRATION-PLAN.md) | The move: decisions, what was found in production, the build order, the swap. |
| [docs/live-runner-pool.md](docs/live-runner-pool.md) | What the pool service expects of the orchestrator beside it: the admission webhook, the administrative endpoints, the probe, the events. |
| [docs/tunnel.md](docs/tunnel.md) | The connection a member's machine opens. |
| [docs/pool-service.md](docs/pool-service.md) | Every setting of the pool service. |
| [docs/edge.md](docs/edge.md) | The edge: what is built, its three listeners, its settings. |
| [docs/swap-runbook.md](docs/swap-runbook.md) | Moving a running region from the go-livepeer orchestrator to livepeer/node, step by step, and going back. |
| [docs/gateway-notice.md](docs/gateway-notice.md) | What customers' gateways are told about the move. |
| [web/README.md](web/README.md) | The three sites: building, configuring, hosting. |
| [deploy/README.md](deploy/README.md) | Deploying a region and the sites. |

## Where the work stands

| Step | Work |
| --- | --- |
| 0 | This repository: the pool and the tunnel, out of the fork |
| 1 | `openpool-edge`, against an off-chain livepeer/node |
| 2 | Money end to end on a devnet: fees, the pot read from the chain, a payout |
| 3 | A real gateway client against that run |
| 4 | Deployment files and documents for the new arrangement |
| 5 | The swap, in production |
| 6 | The fork retired |

Work is tracked with [beads](https://github.com/gastownhall/beads), not in this file: `bd ready` lists what can be started and `bd list --status in_progress` what is under way. What each step is, and when it is done, is in [the plan](MIGRATION-PLAN.md#build-order).

## Contributing

Contributions are welcome. [CONTRIBUTING.md](CONTRIBUTING.md) says how to set up, what a change needs before it is merged, and how work is picked up. In short: run `make check`, say in the commit what now exists and why, and keep the documents true.

Found a way to take money from the pool or its members, or to run something on a member's machine that the pool did not sign? Please report it privately, through this repository's security advisories, and not in a public issue.

## Licence

[MIT](LICENSE). The tunnel command and its two packages came from [go-livepeer](https://github.com/livepeer/go-livepeer) and keep its notice, in [LICENSE.go-livepeer](LICENSE.go-livepeer).
