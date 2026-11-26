# Running the pool service

The pool service is one binary, `openpool`, run once per region beside that region's orchestrator. What it does and why is in [DESIGN.md](../DESIGN.md); deploying a whole region with compose is in [deploy/README.md](../deploy/README.md). This page is its settings, and the two images members' machines pull.

## Configuration

Configuration comes from `OPENPOOL_*` environment variables. Any of them can be given as `<NAME>_FILE`, naming a file that holds the value.

| Variable | Required | Default | Meaning |
| --- | --- | --- | --- |
| `OPENPOOL_REGION_ID` | yes | | Short id of this region, e.g. `us-east`: lowercase letters, digits and dashes |
| `OPENPOOL_REGION_NAME` | | the id | Name shown to people, e.g. `US East` |
| `OPENPOOL_LISTEN` | | `127.0.0.1:8090` | Address the API listens on |
| `OPENPOOL_PUBLIC_URL` | yes | | This API's address as the sites and agents reach it |
| `OPENPOOL_DB_PATH` | | `openpool.db` | The SQLite file |
| `OPENPOOL_ORCHESTRATOR_URL` | yes | | The orchestrator's public service address, which runners connect to |
| `OPENPOOL_ORCHESTRATOR_CLI_URL` | | `http://127.0.0.1:7935` | The orchestrator's CLI port |
| `OPENPOOL_ORCHESTRATOR_PROBE_URL` | | the orchestrator's service address | Where runners are tested. With livepeer/node, `openpool-edge`'s listener for the pool service, the same address as `OPENPOOL_ORCHESTRATOR_CLI_URL` |
| `OPENPOOL_ORCHESTRATOR_INSECURE_TLS` | | `false` | `true` skips certificate verification when testing runners through the orchestrator, for one that serves its default self-signed certificate |
| `OPENPOOL_POOL_SECRET` | yes | | The orchestrator's `-liveRunnerPoolSecret` |
| `OPENPOOL_RECONCILE_INTERVAL` | | `15s` | How often the service looks over the registered runners: which are due a test, which to drain, which run an old version |
| `OPENPOOL_SESSION_SECRET` | yes | | Signs session tokens; at least 32 characters, the same in every region |
| `OPENPOOL_SESSION_TTL` | | `12h` | How long a sign-in lasts |
| `OPENPOOL_SIGN_IN_DOMAINS` | | `app.open-pool.com` | Domains a wallet sign-in message may be for, comma-separated |
| `OPENPOOL_CHAIN_ID` | | `42161` | Chain id in wallet sign-in messages (Arbitrum One) |
| `OPENPOOL_ADMIN_EMAIL` | yes | | The operator's email, where sign-in codes and notices go |
| `OPENPOOL_ADMIN_URL` | | `https://admin.open-pool.com` | The admin site, for links in emails |
| `OPENPOOL_RESEND_API_KEY` | | | Resend API key |
| `OPENPOOL_RESEND_BASE_URL` | | Resend's own | Base URL of a Resend-compatible API |
| `OPENPOOL_MAIL_FROM` | | | From address of the emails |
| `OPENPOOL_ALLOWED_ORIGINS` | | the three Open Pool sites | Sites whose pages may call this API, comma-separated |
| `OPENPOOL_TUNNEL_IMAGE` | | | The image holding `livepeer_runner_tunnel` that member machines run beside each app, pinned by digest (`name@sha256:…`). Without it the agent is not offered and members start their runners by hand |
| `OPENPOOL_AGENT_IMAGE` | | `tztcloud/openpool-agent:latest` | The member agent's image, shown in the install command |
| `OPENPOOL_COMPOSE_KEY_FILE` | | `openpool-compose.key` | The key that signs the compose files agents apply. Created on first start. Keep it: agents trust the key they were installed with |
| `OPENPOOL_KAFKA_BROKERS` | | | Kafka brokers the orchestrator's events are read from, comma-separated |
| `OPENPOOL_KAFKA_TOPIC` | | | The orchestrator's `-kafkaOrchestratorTopic`. One topic per region |
| `OPENPOOL_KAFKA_GROUP` | | `openpool-<region id>` | Consumer group, which is how the service remembers where it stopped reading |
| `OPENPOOL_KAFKA_USER`, `OPENPOOL_KAFKA_PASSWORD` | | | Sign in to Kafka with SASL over TLS |
| `OPENPOOL_ETH_RPC_URL` | | | Ethereum node the payout wallet sends through and the pot is read from. Needed by either |
| `OPENPOOL_REDEMPTION_WALLET` | | | With livepeer/node: the account this region's node redeems tickets with. Setting it makes the service read the pot from the chain |
| `OPENPOOL_ORCHESTRATOR_ADDRESS` | with the redemption wallet | | The on-chain orchestrator the tickets pay: the node's `OrchestratorAddress` |
| `OPENPOOL_CONTROLLER_ADDRESS` | off Arbitrum One | Livepeer's Controller on Arbitrum One | The Livepeer protocol's Controller contract, which names the TicketBroker and the RoundsManager |
| `OPENPOOL_PAYOUT_KEYSTORE` | | | Keystore file of this region's payout wallet |
| `OPENPOOL_PAYOUT_PASSWORD` | | | The keystore's password; give it as `OPENPOOL_PAYOUT_PASSWORD_FILE` |
| `OPENPOOL_PAYOUT_INTERVAL` | | `30s` | How often windows are checked and payments moved forward |
| `OPENPOOL_SETTLE_DELAY` | | `10m` | How long after a window's last round the window is closed, so events in flight are counted |

Without `OPENPOOL_RESEND_API_KEY` and `OPENPOOL_MAIL_FROM`, email is not sent: notices and the operator's sign-in code are written to the service's log instead. That is for local development only.

Without Kafka, earnings are recorded only from events uploaded to `POST /v1/orchestrator/events`. Without a payout wallet, payout batches are built and can be approved, and nothing is paid.

## The pot, beside livepeer/node

The go-livepeer fork publishes an event for each ticket it redeems, and the pot is their sum. livepeer/node publishes none, so with `OPENPOOL_REDEMPTION_WALLET` set the service reads the chain instead:

- It counts what TicketBroker paid `OPENPOOL_ORCHESTRATOR_ADDRESS` in transactions sent by `OPENPOOL_REDEMPTION_WALLET`, and nothing else. An orchestrator with several regions gives each region's node a wallet of its own, so each region counts only its own node's redemptions.
- It counts the amount paid, which is the ticket's face value unless the customer's deposit and reserve ran short.
- It reads only finalized blocks, once per `OPENPOOL_PAYOUT_INTERVAL`, and remembers where it stopped. On Arbitrum One the finalized block is about seventeen minutes behind the newest.
- It starts at the finalized block the first time it runs with the setting. Earlier redemptions are not looked for.
- A payout window is not closed until the chain has been read into the round after the window's last. While the Ethereum node does not answer, windows wait, and the log says `the chain was not read for redemptions` on every pass. The admin site's payouts page shows the block and round read through, and, when the reading is stuck, why and since when (`GET /v1/admin/wallet`, under `pot`).
- The Ethereum node must answer `eth_getLogs` and the `finalized` block tag. One that limits how many blocks a query may cover is asked for fewer.

Events of redeemed tickets are still accepted, so the fork's are counted while it runs. A redemption that arrives both ways is counted once.

The orchestrator is started in pool mode, pointing at this service:

```bash
livepeer -orchestrator -useLiveRunners \
  -liveRunnerAuthWebhookUrl https://us-east.api.open-pool.com/v1/orchestrator/admit \
  -liveRunnerPoolSecret <the same secret as OPENPOOL_POOL_SECRET> \
  -monitor -kafkaBootstrapServers <kafka> -kafkaOrchestratorTopic <topic> \
  …
```

It needs no `-liveRunnerPrices` file: the pool service sends the orchestrator the prices of the apps in its catalog, when the catalog changes and every ten seconds, so an orchestrator that restarted has them back at once.

## The member agent

A member's machine runs one agent per region it joined. The agent fetches the machine's compose file from this service, checks the pool's signature and its own allowlist, applies the file with Docker, and reports back. The member starts it once with the command their machine's page shows; [DESIGN.md](../DESIGN.md#the-member-agent) describes what it accepts and what it does when things go wrong.

The pool needs two images in a registry its members can pull from:

```bash
# The agent.
docker build -f docker/Dockerfile.agent --build-arg VERSION=0.1.0 -t tztcloud/openpool-agent:0.1.0 .
docker push tztcloud/openpool-agent:0.1.0

# The tunnel. Pushing prints the digest OPENPOOL_TUNNEL_IMAGE needs.
docker build -f docker/Dockerfile.runner-tunnel -t tztcloud/livepeer-runner-tunnel:0.1.0 .
docker push tztcloud/livepeer-runner-tunnel:0.1.0
```

Then set `OPENPOOL_AGENT_IMAGE=tztcloud/openpool-agent:0.1.0` and `OPENPOOL_TUNNEL_IMAGE=tztcloud/livepeer-runner-tunnel@sha256:<digest>`. Changing the tunnel image changes every machine's compose file, so every agent restarts its tunnels on its next round; sessions in progress on them end.

The agent takes `--pool` (this service's public address), `--key` (the compose public key, which the service logs at start and `GET /v1/public/pool` returns), and `--interval` (default `30s`), and reads the machine's credential from `OPENPOOL_CREDENTIAL` or the file named by `OPENPOOL_CREDENTIAL_FILE`.
