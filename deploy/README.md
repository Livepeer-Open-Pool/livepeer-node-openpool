# Deploying Open Pool

> **These files run the pool on livepeer/node.** They have been started and used on one machine, with no chain (`./e2e.sh region`) and on-chain on a devnet through to a member's payout (`./e2e.sh region-chain`), and the node in them has been started on Arbitrum One with a wallet holding nothing. They have not run in production: what runs there today is the go-livepeer fork's orchestrator, deployed from the fork. Moving a running region from the one to the other is in [the plan](../MIGRATION-PLAN.md#the-swap).

Two compose files, deployed separately, both behind a Traefik you already run:

| Directory | What it runs | How many |
| --- | --- | --- |
| [`region/`](region/docker-compose.yml) | livepeer/node, the edge beside it, Kafka (one Redpanda node) and the pool service | one per region, each on its own host |
| [`sites/`](sites/docker-compose.yml) | the public, member and admin sites | one, anywhere |

Neither builds anything: they run images from a registry, by the tags in their `.env`.

## 1. Build and publish the images

```bash
./build-images.sh        # builds and tags seven; pushes nothing
```

It ends by listing the tags and the `docker push` commands. A registry may make a repository private when an image is first pushed to it, as Docker Hub does on an account set that way; the host then cannot pull it, and `preflight.sh` says so. The images a deployment runs:

| Image | What it is | Runs |
| --- | --- | --- |
| `livepeer/node:v<version>` | the orchestrator. Livepeer's own image, pulled, not built here | in `region/` |
| `tztcloud/openpool-edge:<version>` | the edge | in `region/` |
| `tztcloud/openpool:<version>` | the pool service | in `region/` |
| `tztcloud/livepeer-runner-tunnel:<version>-<commit>` | the tunnel, alone | on members' machines, beside each app |
| `tztcloud/openpool-agent:<version>` | the member agent | on members' machines |
| `tztcloud/openpool-web-marketing:<version>` | the public site | in `sites/` |
| `tztcloud/openpool-web-member:<version>` | the member site | in `sites/` |
| `tztcloud/openpool-web-admin:<version>` | the admin site | in `sites/` |

Members' machines pull the agent and the tunnel, so those two must be in a registry anyone can pull from.

**The tunnel is named by digest.** A machine is told to run images by digest, never by tag, and a registry assigns the digest when the image is pushed. After pushing the tunnel:

```bash
docker image inspect --format '{{index .RepoDigests 0}}' tztcloud/livepeer-runner-tunnel:<tag>
```

prints `tztcloud/livepeer-runner-tunnel@sha256:…`, which is the value of `TUNNEL_IMAGE` below.

**The tunnel checks the orchestrator's certificate.** A tunnel image built here is for an orchestrator behind Traefik with a certificate an authority signed, which is what these files make. It does not connect to a go-livepeer orchestrator serving its own certificate.

**The public site is built for its addresses.** Its pages carry their own address and the member site's. They default to `https://open-pool.com` and `https://app.open-pool.com`; for others, set `OPENPOOL_SITE_URL` and `OPENPOOL_MEMBER_URL` when building.

## 2. A region

On the region's host, with this directory copied there:

```bash
cd region
cp .env.example .env        # and fill it in
```

`.env` holds the image tags, the names (`ORCH_HOST`, `POOL_API_HOST`, the three sites' hosts), your Traefik's network, entrypoint and certificate resolver, the chain's RPC address, the two accounts, the ticket's size and the operator's email. Point the DNS of `ORCH_HOST` and `POOL_API_HOST` at the host.

### The two accounts

| Setting | What it is | Its key |
| --- | --- | --- |
| `ORCH_ADDRESS` | the orchestrator registered on-chain: tickets are made out to it, and their value is credited to it | not needed on this host, and better kept off it |
| `REDEMPTION_WALLET` | the wallet this region's node redeems winning tickets with, and pays the gas from | `secrets/node_keystore` |

**Each region has a redemption wallet of its own.** The pool service reads this region's pot from the chain as what `REDEMPTION_WALLET` redeemed for `ORCH_ADDRESS`. Two nodes redeeming from one wallet would each have the other's tickets counted in its pot. `./preflight.sh` refuses to pass when another container on the host has this wallet's key. The wallet holds only ETH for gas.

The orchestrator must be active on-chain, and must keep 100% of fees (a fee share of 0% to delegators): the payout rule takes the whole of what the node redeems as the pot. Registering it, staking and calling reward are done from wherever its key is, with `livepeer chain` ([livepeer/node's guide](https://github.com/livepeer/node/blob/main/docs/chain.md)); nothing here does them. livepeer/node does not call reward and does not start the protocol's rounds.

### The ticket

`TICKET_FACE_VALUE` (wei) and `TICKET_WIN_PROB` (a number out of 2^256) are yours to choose; go-livepeer worked them out, livepeer/node does not. A customer pays in tickets that win now and then: each win pays the face value, and the two numbers multiplied are what a ticket is worth on average.

Four things bound them, and `./preflight.sh` checks the first and the last against today's gas price:

| Bound | Why |
| --- | --- |
| The face value is many times what redeeming a ticket costs in gas | The node redeems nothing whose face value is not above its gas limit times its fee cap, and a ticket not redeemed within two rounds is lost. Gas prices move: a face value a hundred times today's cost leaves room for a large rise |
| The face value is no more than a customer's reserve lets this orchestrator claim in a round, which is the reserve divided by the number of active orchestrators | A winning ticket is paid from the customer's deposit, and from the reserve if the deposit has run out. Within this bound a win is paid either way. A signer also refuses a face value above its deposit |
| A ticket's average worth is no more than the smallest payment a customer makes | A customer pays for a session with at least one ticket, so the average worth is the least any session costs, however little was used. For an app priced by the hour the first payment is ten seconds' worth; for one priced per request it is the request |
| A ticket's average worth is at least a hundredth of the largest single payment, and no more than 3,000,000,000,000 wei | A payment is at most a hundred tickets. And a `livepeer signer` accepts no ticket worth more than that on average unless its operator raises `MaxTicketEV` |

**Worked for the region that exists, on 2026-11-26.** The one wallet that pays it holds a deposit of 0.1875 ETH and a reserve of 0.15 ETH, of which this orchestrator may claim 0.0015 ETH a round. Redeeming a ticket costs about 3.9e12 wei (190,000 gas at 0.02 gwei). The cheapest app is $0.02 an hour, which at $1,692 an ETH is 3.3e10 wei for ten seconds.

```
TICKET_FACE_VALUE=400000000000000
TICKET_WIN_PROB=9263367138985295633885678800695032628261598773251245123156606720633050371
```

A win pays 0.0004 ETH: a hundred times its gas, a quarter of what the reserve covers in a round, and the face value of most tickets redeemed on Arbitrum One in the days before (the middle one of 78 looked at), so it is nothing a gateway has not seen. A ticket wins 1 time in 12,500 and is worth 3.2e10 wei on average, just under the smallest payment. The winning probability is 2^256 − 1 divided by 12,500.

Two things follow from these numbers and are worth knowing before the first customer:

- **A short request on an app priced by the hour costs ten seconds' worth,** because that is the first payment and a single request's unused credit is not carried to the next. An app whose requests take a second or two is better priced per request (`fixed`), at what a request should cost.
- **At a few hundred requests a day a ticket wins about once in six weeks.** A payout window with work done in it and nothing redeemed pays nobody; the win, when it comes, goes to whoever earned in that window. With one member that changes nothing. With several, a longer window (the admin site's setting) evens it out better than a smaller ticket, which gas would eat.

### Secrets

Each is a file in `region/secrets/`. All of them must exist before the first start.

| File | What it holds | How to make it | Read by |
| --- | --- | --- | --- |
| `pool_secret` | shared by the edge and the pool service | `openssl rand -hex 32` | others |
| `session_secret` | signs sign-in sessions; **the same file in every region** | `openssl rand -hex 32`, once, then copied | others |
| `bootstrap_secret` | what registers a runner with the node; only the edge has it | `openssl rand -hex 32 \| tr -d '\n'` | others, or user 65532 alone |
| `node_keystore` | the key file of `REDEMPTION_WALLET` | `livepeer chain account create`, below | **user 65532 alone** |
| `node_keystore_password` | that key's password | any way that writes no newline | **user 65532 alone** |
| `payout_keystore` | the key file of this region's payout wallet | `geth account new`, or any tool that writes a keystore file | others |
| `payout_password` | that key's password | | others |
| `resend_api_key` | the Resend API key the operator's emails are sent with | from Resend | others |

```bash
chmod 700 secrets && chmod 644 secrets/*
sudo chown 65532:65532 secrets/node_keystore secrets/node_keystore_password
sudo chmod 400 secrets/node_keystore secrets/node_keystore_password
```

The directory is closed to other users of the host; the files inside are readable so that the pool service and the edge, which do not run as root in their containers, can read the ones they are given.

Two things about what livepeer/node reads are unlike the rest:

- **It reads a secret byte for byte.** A newline at the end of `bootstrap_secret` or `node_keystore_password` is part of the secret. For the bootstrap secret that never works, because the edge cannot send a newline; the edge refuses to start on such a file. `echo` and most editors write one: use `printf %s` or `tr -d '\n'`.
- **It reads a key only from a file that is its own.** The node runs as user 65532 and refuses a keystore or password file that anyone but its owner can read. Hence the `chown` and `chmod 400` above.

To make the redemption wallet with the node's own image, so that key and password agree to the byte:

```bash
umask 077
openssl rand -hex 24 | tr -d '\n' > secrets/node_keystore_password
docker run --rm --user "$(id -u)" -v "$PWD/secrets:/s" livepeer/node:v1.0.10 \
  chain --config= account create --keystore-file /s/node_keystore --keystore-password-file /s/node_keystore_password
```

(`--user` lets the container read the password file you just made; with a rootless Docker, leave it out.) It prints the address, which is `REDEMPTION_WALLET`. Back the key file and the password up, send the wallet ETH for gas, and then give both files to user 65532 as above.

`SECRETS_DIR` in `.env` says where this directory is. Give its full path when the compose file is run from somewhere else, as Portainer does with a stack.

### Check it against what already runs on the host

```bash
./preflight.sh          # with sudo if Docker needs it
```

It starts nothing and changes nothing. It says what is still missing (settings, secrets, images not yet in the registry, names that do not resolve), asks the Ethereum node the things the region will ask it, and says whether starting the region could touch anything already running:

- a Traefik router or service with one of this region's names, or a rule for one of its hostnames, on another container;
- another container with the redemption wallet's key;
- a Docker network overlapping the region's inner one;
- a port published on the host (the region publishes none);
- a TCP router that takes the orchestrator's name, which the go-livepeer orchestrator these files replace has.

Of the Ethereum node it checks the chain, the `finalized` block, a search of the logs of 10,000 blocks, and that the redemption wallet holds ETH. Of the secrets it checks who can read each, that the node's key is the redemption wallet's, and that the bootstrap secret has no newline.

Everything the region creates is named after it: the compose project `openpool-<region>`, its volumes and inner network, and the Traefik routers `openpool-api-<region>`, `openpool-orch-<region>` and `openpool-edge-<region>`. It joins your Traefik's network and adds nothing else to it.

### Start it

```bash
docker compose up -d
docker compose ps                                  # all healthy
curl https://<POOL_API_HOST>/healthz               # 200
curl https://<ORCH_HOST>/discovery                 # the node, through Traefik: [] until a runner is active
docker compose logs edge | grep "registered with the node"
```

No `-k`: the orchestrator's name has a certificate an authority signed.

### What Traefik is asked to do

| Service | Router | Why |
| --- | --- | --- |
| pool service | `POOL_API_HOST`, to port 8090 | browsers call it from the three sites |
| edge | `ORCH_HOST`, paths under `/runners/`, to port 8945 | members' machines register there and hold their tunnels open |
| node | everything else of `ORCH_HOST`, to port 8935 | customers: discovery, sessions, payments, the apps |

All three are HTTP routers on the same HTTPS entrypoint with a certificate from `TRAEFIK_CERTRESOLVER`. The resolver must be one that issues certificates: gateways and members' tunnels check the orchestrator's, and browsers the pool service's. `./preflight.sh` warns when your Traefik is serving its own self-signed certificate.

Three things the node needs of the proxy, all of which Traefik does unasked:

- **The host is passed on.** A node told its public address answers only requests for that name. That is also why the edge is told the same address: it reaches the node on the inner network and asks for that name too.
- **WebSocket connections are passed on,** and left open: a member's tunnel is one, for as long as the machine runs.
- **Nothing else is in front.** The files have been tried with Traefik alone. A proxy such as Cloudflare's in front of `ORCH_HOST` would have to carry a WebSocket connection for days and a long streamed answer without cutting either, and that has not been tried: point `ORCH_HOST` at the host itself.

The node's metrics port and the edge's two inner ports listen only on the compose file's inner network, at fixed addresses. They are not reachable from the Traefik network or from outside. Whoever can reach the edge's inner ports can use members' apps without paying and change any runner's state: nothing else may be put on that network.

### After the first start

1. **Fund the payout wallet** with ETH on Arbitrum. The admin site shows its address and balance.
2. **Sign in to the admin site** and set the region up: GPU models, apps, the terms. A region takes applications once the pool's terms are published in it.
3. **Tell your customers** the orchestrator's address, `https://<ORCH_HOST>`. A gateway's `livepeer signer` names it in `Orchestrators`, or its discovery webhook returns `https://<ORCH_HOST>/discovery`.

### Trying it without a chain

To check names, Traefik and secrets before going on-chain, start with the node off-chain and no wallets:

```bash
docker compose -f docker-compose.yml -f offchain.override.yml up -d
```

It needs only `pool_secret`, `session_secret`, `bootstrap_secret` and `resend_api_key` in `secrets/`. Everything works except payments: sign in, define apps, connect a machine, call an app. Start again without the override when ready; the volumes are kept.

`./e2e.sh region`, in the repository's root, does this on one machine with a Traefik of its own, and puts a member's machine and a customer through it.

## 3. The sites

```bash
cd sites
cp .env.example .env                    # the three tags, the three hosts, your Traefik
cp config.example.json config.json      # your regions
docker compose up -d
```

`config.json` is mounted into all three sites and read by the browser each time a site is opened. It names the regions with their API addresses, in the order the sites list them and ask them. Adding a region is adding it to this file: nothing is rebuilt or restarted.

Each region's `.env` must name the three sites' hosts, or its pool service refuses their calls.

## 4. Another region

A second region is the `region/` directory on another host with its own `.env` (another `REGION_ID`, names, **redemption wallet**, payout wallet, Kafka topic) and **the same `session_secret`**. `ORCH_ADDRESS` may be the same orchestrator. Then add it to the sites' `config.json`. Regions share nothing else: each has its own members, catalog, books and wallet. The admin site copies apps between regions and publishes the pool's terms to all of them.

## Keeping it running

- **Back up the `openpool` volume.** It holds the region's database (members, earnings, payments) and the key that signs what members' machines run. Without the key every member has to install the agent again.
- **Keep the `node` volume.** It holds the winning tickets the node has not redeemed yet. `docker compose exec node livepeer orchestrator redemptions` lists them; livepeer/node's [recovery guide](https://github.com/livepeer/node/blob/main/docs/payment-recovery.md) says what each state means.
- **Upgrade** by changing a tag in `.env`, then `docker compose pull && docker compose up -d`. The pool service is back within seconds; Traefik routes to it once it is healthy. Upgrading the orchestrator is changing `NODE_IMAGE`; `NODE_VERSION` in the repository's root is the release the tests ran against.
- **Restarting the node** ends the sessions it has; members' tunnels stay up, and the edge registers the runners again when the node is back. **Restarting the edge** drops every tunnel: each machine reconnects and is tested again before it serves, so the pool is away for as long as a test takes.
- **Watch the Ethereum node.** While it does not answer, the node takes no payments, redeems nothing, and the pool service closes no payout window. `docker compose logs openpool | grep "chain was not read"` says when the pot could not be read.
- **Changing `TUNNEL_IMAGE`** changes what every machine runs, so every agent restarts its tunnels on its next round and sessions on them end. Do it when the pool is quiet.
- **A new version of an app** is released on the admin site, not here. It reaches machines a few at a time.
- **Logs:** `docker compose logs -f openpool`, `edge` and `node`. With no Resend key the operator's sign-in code is written to the pool service's log instead of being emailed.
