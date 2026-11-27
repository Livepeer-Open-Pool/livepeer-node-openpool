# The swap: one region from the go-livepeer orchestrator to livepeer/node

This is the list for the day a running region is moved. It is written for the region that exists, `eu-central` on `gpu-eu-central`, whose files are in `/opt/openpool/eu-central`; for another, read its own names for these.

**What it has been tried on.** Every program in the new arrangement has run together with real payments on a devnet (`./e2e.sh`). The files in `deploy/region` have been started behind a real Traefik on one machine, with no chain (`./e2e.sh region`) and on-chain on the devnet, where a paid request ended as a payment to a member (`./e2e.sh region-chain`). The swap itself has been rehearsed on one machine (`./e2e.sh swap`): the images production runs today, started from the compose files on the host (the copies in the repository are theirs byte for byte), with a member's machine serving; then steps 1, 3, 4 and 5 below; then [going back](#going-back). The books came through both ways, and the machine served at each stage.

**What the rehearsal does not show.** It has no chain: the node's wallet, the Ethereum node and the pot are not in it; `./e2e.sh region-chain` has those, on a devnet, without the swap. Its Traefik has a certificate made for the run, not one your resolver issued. The member's tunnel is replaced by hand, where in production each member's agent does it. And it is one machine with one member, not a host with other things on it, which is what `preflight.sh` is for. So the steps are still ordered so that each can be checked before the next.

**What stops and for how long.** Customers' sessions open at the swap end. Members' runners are away from the moment the old orchestrator stops until each has reconnected and passed a test: a few minutes if nothing goes wrong. Nothing is asked of a member whose agent is running. A machine whose agent is stopped keeps the old tunnel. The edge admits it, as the swap showed, but it does not check the orchestrator's certificate and never follows a later change of tunnel, so see that agents run.

## As run, 2026-11-26

The swap of `eu-central` was run on 2026-11-26 at 21:58 UTC by the steps below. From `docker compose up` to three runners active on the new orchestrator took 40 seconds.

- **Step 2 was skipped.** No session was open, no paid session had started since 18 October, and the only traffic was the pool's own tests. The apps were not paused.
- **Step 3 gave `0`.**
- **The orchestrator's name had no certificate for a few seconds.** The old orchestrator took its connections as TCP and served its own, so Traefik had never asked for one. It was issued within seconds of the new router appearing; a `curl` in that gap fails on a self-signed certificate.
- **The old tunnels reconnected to the edge on their own**, five seconds after it started, and passed their tests. Twenty-four seconds later the machine's agent had replaced them with the new tunnel, which checks the certificate, and those passed too.
- **Step 7, an hour later.** A signer of `livepeer/node` on another machine, with a gateway wallet holding a deposit and a reserve, found the speech app through the orchestrator's discovery; Livepeer's gateway SDK paid for one request and got 62 KB of audio back. The session was in the books within seconds: paid, completed, 389 ms, a fee of 1,281,537,974 wei credited to the member whose machine served it. The app's test in the admin site says which path and body an app takes; `gateway_client.py` posts to the app's root, which suits an app that answers there.
- **Step 8, the next day.** The gateways were told on 2026-11-27.
- **The sites followed the next day.** The swap leaves them alone. On 2026-11-27 the three were moved to the `0.3.0` images by changing the tags in `/opt/openpool/sites/.env`, six seconds from `docker compose up` to healthy; the old tags are in `.env.before-0.3.0` beside it. Their icons are pictures again (`openpool-iim`).

The backups of step 1 are in `/opt/openpool/before-swap` on the host, with the new wallet's key and password beside them, and in one archive off the host.

## Before the day

Each of these is a bead; `bd show <id>` has the detail.

| | What | Bead |
| --- | --- | --- |
| 1 | The ticket's face value and winning probability are chosen: 0.0004 ETH, 1 in 12,500 ([how](../deploy/README.md#the-ticket)) | done, `openpool-6hk.13` |
| 2 | The Arbitrum RPC is one that stays up. The old region reaches the host's own balancer by its public name, out through a proxy and back, and loses about three requests a day on the way. The new `.env` names the balancer as the container it is on Traefik's network; `preflight.sh` asked it everything the region will | done, `openpool-6tv` |
| 3 | It is known who starts the protocol's rounds, since the node does not. Looked at 2026-11-26: seven accounts started the last thirty, each within about 24 seconds. [What that means](architecture.md#what-is-given-up) | done, `openpool-6hk.22` |
| 4 | The images are built from one commit and pushed: `./build-images.sh`, then the tunnel's digest | `openpool-6hk.14` |
| 5 | The region's redemption wallet exists, holds ETH for gas, and its key and password are backed up somewhere that is not this host | `openpool-6hk.14` |
| 6 | Gateways have [the notice](gateway-notice.md) and the time | `openpool-6hk.14` |
| 7 | The agent runs on every machine that is serving: `docker ps` on the machine shows `openpool-agent-…` up. The admin site cannot tell you, since a machine's "last seen" also moves when one of its runners connects (`openpool-6hk.24`). Looked at 2026-11-26: one machine was serving, its agent had been stopped for three weeks, and it has been started | `openpool-6hk.14` |

## The new files, beside the old

On the host, with nothing stopped. The old files stay where they are and are not edited.

```bash
cd /opt/openpool
cp -a eu-central eu-central.before-swap          # the way back: compose file, .env, secrets
mkdir eu-central-node && cd eu-central-node      # the new region's directory, and it keeps this name
# copy deploy/region/{docker-compose.yml,offchain.override.yml,preflight.sh,.env.example} here
cp .env.example .env                              # and fill it in, from the old .env where a setting has kept its name
cp -a ../eu-central/secrets secrets
```

In `.env`: `REGION_ID`, the names, the Traefik settings, `KAFKA_TOPIC`, `ADMIN_EMAIL` and `MAIL_FROM` are what they were. `NODE_IMAGE`, `EDGE_IMAGE`, `ORCH_ADDRESS`, `REDEMPTION_WALLET`, `TICKET_FACE_VALUE` and `TICKET_WIN_PROB` are new. `REGION_ID` must not change: the compose project, and with it the pool service's volume, is named after it.

In `secrets/`: add `bootstrap_secret`, `node_keystore` and `node_keystore_password` as [the guide](../deploy/README.md#secrets) has them, and give the last two to user 65532, mode 400. `pool_secret`, `session_secret`, `payout_keystore`, `payout_password` and `resend_api_key` are kept as they are. `orch_secret`, `orch_eth_password` and `orch_keystore/` are the old orchestrator's and are no longer read; leave them until [afterwards](#afterwards).

```bash
sudo ./preflight.sh
```

It must end with no problem. Some warnings are expected while the old region runs, and say what the swap will meet: that the project `openpool-eu-central` already exists; that its `redpanda` and `openpool` volumes exist and will be used, which is the point; that the `orchestrator` volume is the old orchestrator's; and that the old orchestrator has a TCP router for the orchestrator's name. Any other warning is to be understood before the day.

## The day

1. **Back up what cannot be made again.**

   ```bash
   mkdir -p /opt/openpool/before-swap && cd /opt/openpool/before-swap
   sudo docker run --rm -v openpool-eu-central_openpool:/data -v "$PWD":/out alpine sh -c \
     'apk add -q sqlite && sqlite3 /data/openpool.db ".backup /out/before-swap.db" && cp /data/openpool-compose.key /out/'
   sudo docker run --rm -v openpool-eu-central_orchestrator:/data -v "$PWD":/out alpine tar czf /out/orchestrator-volume.tgz -C /data .
   ```

   The first takes a consistent copy of the database while the pool service runs, and the key that signs what members' machines run. Copy the three files off the host.

2. **Pause the apps** on the admin site, so no new work starts. Wait for sessions to end.

3. **See what the old orchestrator still has to redeem.** Its winning tickets are in `lpdb.sqlite3` in its volume:

   ```bash
   sudo docker run --rm -v openpool-eu-central_orchestrator:/data alpine sh -c \
     'apk add -q sqlite && f="$(find /data -name lpdb.sqlite3 | head -1)" && sqlite3 "$f" "SELECT count(*) FROM ticketQueue WHERE redeemedAt IS NULL AND txHash IS NULL"'
   ```

   `0` is expected: on 2026-11-26 the table had never held a ticket. If it is not `0`, wait: a ticket is redeemed some forty blocks after it was made. What the old orchestrator redeems reaches the pool service as it always has, through Kafka.

4. **Start the new files, and remove what they replace.**

   ```bash
   cd /opt/openpool/eu-central-node
   sudo docker compose pull
   sudo docker compose up -d --remove-orphans
   ```

   `--remove-orphans` is not optional. The old orchestrator's container is no service of the new file; left running, its TCP router takes every connection to the orchestrator's name before the new routers see one. Redpanda and the pool service's volume are the same ones as before: the project's name has not changed.

5. **Check, in this order.** Each line is something the one after it needs.

   ```bash
   sudo docker compose ps                                              # redpanda, node, edge, openpool: healthy
   sudo docker compose logs edge | grep "registered with the node"     # the edge and the node agree on the bootstrap secret and the node's name
   curl -fsS https://orch-eu-central.open-pool.com/discovery           # no -k: the certificate is one an authority signed. [] for now
   sudo docker compose logs openpool | grep "the pot is read from the chain from here on"
   sudo docker compose logs openpool | grep -c "prices not pushed"     # a few at the start, then no more
   ```

6. **Resume the apps** on the admin site. The pool service now names the new tunnel image; each member's agent fetches its new compose file within its interval and replaces its tunnels, which register with the edge, are tested, and go active. On the admin site the runners come back one by one; `sudo docker compose logs -f edge` shows each.

7. **One paid request**, from a gateway of your own or with `test/e2e/gateway_client.py` and your signer:

   ```bash
   uv run --no-project --python 3.12 --with livepeer-gateway==1.0.0 python test/e2e/gateway_client.py <your signer's URL> <an app's name>
   ```

   Then on the admin site: the session is there, with a fee. That is the whole path: discovery, payment, the node, the edge, the tunnel, the app, the event, the ledger.

8. **Tell the gateways** it is done.

## Going back

Until [afterwards](#afterwards), going back is starting the old files:

```bash
cd /opt/openpool/eu-central-node && sudo docker compose down          # not -v: the volumes are the old arrangement's too
cd /opt/openpool/eu-central && sudo docker compose up -d
```

The old orchestrator's volume was not touched. The pool service's database has one table more than the old service knows, which it does not mind: the new service only adds to the database, and a test holds it to that. Members' agents follow the tunnel image back. What the new node redeemed stays in the books; what it had won and not yet redeemed is in the `node` volume, and is redeemed if the new files are started again while those tickets are still valid, which the protocol counts in rounds.

If the database itself is in doubt, stop the pool service and put `before-swap.db` back in place of `openpool.db`.

## Afterwards

Once a payout window has closed with the new arrangement and been paid (`openpool-6hk.16`):

- `sudo docker volume rm openpool-eu-central_orchestrator`, after the count in step 3 has been `0` for a day.
- Remove `orch_secret`, `orch_eth_password` and `orch_keystore/` from the old region's `secrets/`. That key is also the transcoding orchestrators' on this host, so removing this copy retires nothing but the copy.
- Remove `/opt/openpool/eu-central` and `eu-central.before-swap` once their copies are safe elsewhere. `eu-central-node` keeps its name: Compose mounts the secrets from where the directory is, so renaming it restarts every service.
- Archive the fork.
