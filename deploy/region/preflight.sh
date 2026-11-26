#!/usr/bin/env bash
# Checks this region's files against what already runs on this host, before
# anything is started. It starts nothing and changes nothing: it reads .env,
# the secrets directory, and Docker's lists of containers and networks.
#
#   ./preflight.sh          (with sudo if Docker needs it here)
#
# It answers two questions. Is everything this region needs in place? And
# can starting it touch anything that is already running: a name, a
# hostname, a port or a network that something else has.
#
# It asks the Ethereum node in .env a few questions too, all of them reads:
# which chain it is on, whether it knows the "finalized" block, whether it
# searches logs, and what the redemption wallet holds.
set -uo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"

problems=0 warnings=0
ok()   { printf '  ok    %s\n' "$*"; }
warn() { printf '  WARN  %s\n' "$*"; warnings=$((warnings + 1)); }
bad()  { printf '  FAIL  %s\n' "$*"; problems=$((problems + 1)); }
section() { printf '\n%s\n' "$*"; }

[ -f .env ] || { echo "there is no .env here; copy .env.example to .env and fill it in"; exit 2; }
docker ps >/dev/null 2>&1 || { echo "Docker does not answer; run this with sudo"; exit 2; }
# .env is read the way Compose reads it: NAME=value lines, the value taken
# as it stands, spaces and all. It is not run as a shell script.
while IFS= read -r line || [ -n "$line" ]; do
  case "$line" in ''|'#'*) continue ;; esac
  name="${line%%=*}" value="${line#*=}"
  [[ "$name" =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]] || continue
  case "$value" in \"*\") value="${value#\"}" value="${value%\"}" ;; \'*\') value="${value#\'}" value="${value%\'}" ;; esac
  printf -v "$name" '%s' "$value"
done < .env
project="openpool-${REGION_ID:-}"
secrets="${SECRETS_DIR:-./secrets}"
subnet="${INNER_SUBNET:-172.31.250.0/24}"

# Containers that are not this region's own.
others() { docker ps -a --format '{{.Names}}' --filter "label=com.docker.compose.project" | while read -r c; do
  [ "$(docker inspect -f '{{index .Config.Labels "com.docker.compose.project"}}' "$c")" = "$project" ] || echo "$c"; done
  docker ps -a --format '{{.Names}}' | while read -r c; do
  [ -n "$(docker inspect -f '{{index .Config.Labels "com.docker.compose.project"}}' "$c")" ] || echo "$c"; done; }
others="$(others | sort -u)"
# The key file of this region's redemption wallet among what a container has mounted, if any.
holds_key() {
  local src
  is_address "${REDEMPTION_WALLET:-}" && [ "$REDEMPTION_WALLET" != "$zero" ] || return 0
  docker inspect -f '{{range .Mounts}}{{println .Source}}{{end}}' "$1" | while read -r src; do
    [ -d "$src" ] || continue
    # A monitoring container mounts the whole host; a node mounts its data.
    case "$src" in /|/proc*|/sys*|/dev*|/run*|/var/run*|/etc*|/usr*|/lib*|/boot*|/var/lib/docker|/var/lib/docker/volumes) continue ;; esac
    timeout 20 find "$src" -xdev -maxdepth 3 -type f -size -8k -exec grep -liF "\"${REDEMPTION_WALLET#0x}\"" {} + 2>/dev/null </dev/null | head -1
  done | head -1
}
zero=0x0000000000000000000000000000000000000000
is_address() { [[ "$1" =~ ^0x[0-9a-fA-F]{40}$ ]]; }
# The Ethereum node's address as this host can reach it. The services reach
# it from inside Docker, where it may be another container on Traefik's
# network, known by a name the host does not know: then its address there.
rpc_url() {
  local url="${ETH_RPC_URL:-}" host ip
  host="$(echo "$url" | sed -E 's#^[a-z]+://([^/:]+).*#\1#')"
  if [ -n "$host" ] && ! getent hosts "$host" >/dev/null 2>&1; then
    ip="$(docker inspect -f "{{with index .NetworkSettings.Networks \"${TRAEFIK_NETWORK:-}\"}}{{.IPAddress}}{{end}}" "$host" 2>/dev/null)"
    [ -n "$ip" ] && url="$(echo "$url" | sed -E "s#^([a-z]+://)[^/:]+#\\1$ip#")"
  fi
  echo "$url"
}
# One JSON-RPC call to the Ethereum node in .env; prints the "result", or nothing.
rpc() {
  curl -sS --max-time 20 -H 'content-type: application/json' \
    --data "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"$1\",\"params\":$2}" "$(rpc_url)" 2>/dev/null \
    | tr -d '\n' | sed -n 's/.*"result":\("[^"]*"\|\[[^]]*\]\|{.*}\).*/\1/p'
}
labels_of() { docker inspect -f '{{range $k, $v := .Config.Labels}}{{println $k "=" $v}}{{end}}' "$1" | grep '^traefik\.' || true; }

section "Settings (.env)"
for name in REGION_ID REGION_NAME NODE_IMAGE EDGE_IMAGE OPENPOOL_IMAGE REDPANDA_IMAGE AGENT_IMAGE TUNNEL_IMAGE ORCH_HOST POOL_API_HOST \
  MARKETING_SITE_HOST MEMBER_SITE_HOST ADMIN_SITE_HOST TRAEFIK_NETWORK TRAEFIK_ENTRYPOINT TRAEFIK_CERTRESOLVER ETH_RPC_URL \
  ORCH_ADDRESS REDEMPTION_WALLET TICKET_FACE_VALUE TICKET_WIN_PROB ADMIN_EMAIL MAIL_FROM KAFKA_TOPIC; do
  [ -n "${!name:-}" ] || bad "$name is not set"
done
for old in ORCHESTRATOR_IMAGE ORCH_ETH_ADDRESS ORCH_ONCHAIN_ADDRESS ORCH_REWARD ORCH_PRICE_PER_UNIT ORCH_CLI_TX_ROUTES ORCH_PUBLIC_PORT ORCH_INNER_IP; do
  [ -z "${!old:-}" ] || warn "$old is a setting of the go-livepeer orchestrator and is no longer read: this .env was written for the previous files. Start again from .env.example"
done
case "${TUNNEL_IMAGE:-}" in
  *@sha256:0000000000000000000000000000000000000000000000000000000000000000) bad "TUNNEL_IMAGE is still the placeholder; it is the tunnel image's digest, known once the image is pushed" ;;
  *@sha256:????????????????????????????????????????????????????????????????) ok "TUNNEL_IMAGE is named by digest" ;;
  *) bad "TUNNEL_IMAGE must be named by digest, as name@sha256:…" ;;
esac
for name in ORCH_ADDRESS REDEMPTION_WALLET; do
  if [ "${!name:-}" = "$zero" ]; then bad "$name is still the placeholder"
  elif ! is_address "${!name:-}"; then bad "$name is not an address: 0x and 40 hex digits"; fi
done
if is_address "${ORCH_ADDRESS:-}" && is_address "${REDEMPTION_WALLET:-}" && [ "$ORCH_ADDRESS" != "$zero" ]; then
  if [ "${ORCH_ADDRESS,,}" = "${REDEMPTION_WALLET,,}" ]; then
    warn "the redemption wallet is the orchestrator's own account ($ORCH_ADDRESS): its key, which holds the stake, is then on this host. A wallet of the node's own keeps it elsewhere, and is needed anyway once the orchestrator has a second region"
  else
    ok "tickets are made out to $ORCH_ADDRESS; this node redeems them as $REDEMPTION_WALLET"
  fi
fi
for name in TICKET_FACE_VALUE TICKET_WIN_PROB; do
  [ -z "${!name:-}" ] || [[ "${!name}" =~ ^[1-9][0-9]*$ ]] || bad "$name must be a whole number greater than zero"
done
case "${ADMIN_EMAIL:-}${MAIL_FROM:-}" in *example.com*) bad "ADMIN_EMAIL or MAIL_FROM is still an example address" ;; esac
case "${RESEND_BASE_URL:-}" in
  ""|http://?*|https://?*) ;;
  *) bad "RESEND_BASE_URL must be a full address starting with https://, or empty for Resend itself; the pool service will not start with \"$RESEND_BASE_URL\"" ;;
esac
[ "${ORCH_HOST:-a}" != "${POOL_API_HOST:-b}" ] || bad "ORCH_HOST and POOL_API_HOST are the same name; Traefik tells them apart by name"
case "${ORCH_HOST:-}${POOL_API_HOST:-}" in *:*|*/*) bad "ORCH_HOST and POOL_API_HOST are names alone, with no port and no https://: the orchestrator is advertised at https://<ORCH_HOST>, port 443" ;; esac

section "Secrets ($secrets)"
# What the pool service and the edge read. They do not run as root, and each
# runs as its own user: these are readable by others, and the directory,
# mode 700, is what keeps other users of the host out.
for file in pool_secret session_secret resend_api_key payout_keystore; do
  if [ -s "$secrets/$file" ]; then ok "$file"; else bad "$file is missing or empty"; fi
done
if [ -f "$secrets/payout_password" ]; then ok "payout_password"; else bad "payout_password is missing (an empty file is right for an empty password)"; fi
for file in pool_secret session_secret payout_keystore payout_password resend_api_key; do
  [ -f "$secrets/$file" ] && [ "$(stat -c '%a' "$secrets/$file" | cut -c3)" -lt 4 ] && bad "$file is not readable by the pool service, which does not run as root: chmod 644 it (the directory, mode 700, is what keeps others out)"
done
if [ -d "$secrets" ] && [ "$(stat -c '%a' "$secrets")" != "700" ]; then warn "$secrets is mode $(stat -c '%a' "$secrets"), not 700: other users of this host can read the secrets in it"; fi
# What livepeer/node reads. It runs as user 65532 and reads each of these
# byte for byte.
node_user=65532
# A Docker that maps users (rootless, or userns-remap) gives the container's
# user 65532 another number on the host, which this script cannot know.
mapped=0
docker info -f '{{json .SecurityOptions}}' 2>/dev/null | grep -q 'rootless\|userns' && mapped=1
if [ -s "$secrets/bootstrap_secret" ]; then
  # Counted, not captured: a captured newline is dropped by the shell.
  if [ "$(tail -c 1 "$secrets/bootstrap_secret" | tr -d '[:graph:]' | wc -c)" -gt 0 ] || [ "$(head -c 1 "$secrets/bootstrap_secret" | tr -d '[:graph:]' | wc -c)" -gt 0 ]; then
    bad "bootstrap_secret begins or ends with a space or a newline, which the node takes as part of the secret and the edge cannot send. Write it again: openssl rand -hex 32 | tr -d '\\n' > $secrets/bootstrap_secret"
  else
    ok "bootstrap_secret, with no newline at its end"
  fi
  [ "$(stat -c '%a' "$secrets/bootstrap_secret" | cut -c3)" -ge 4 ] || [ "$(stat -c '%u' "$secrets/bootstrap_secret")" = "$node_user" ] \
    || bad "bootstrap_secret can be read neither by others nor by user $node_user, whom the node and the edge both run as: chown $node_user it, or chmod 644 it"
else
  bad "bootstrap_secret is missing or empty: openssl rand -hex 32 | tr -d '\\n' > $secrets/bootstrap_secret"
fi
for file in node_keystore node_keystore_password; do
  if [ ! -f "$secrets/$file" ] || [ -L "$secrets/$file" ]; then bad "$file is missing, or is not a plain file"; continue; fi
  owner="$(stat -c '%u' "$secrets/$file")" mode="$(stat -c '%a' "$secrets/$file")"
  if [ "$owner" != "$node_user" ] && [ "$mapped" = 1 ]; then warn "$file belongs to user $owner on this host. Docker here maps users, so whether that is the node's user, 65532 in its container, was not checked; the file must be that user's and mode 400"
  elif [ "$owner" != "$node_user" ]; then bad "$file belongs to user $owner. The node runs as user $node_user and will read a key only from a file that is its own: chown $node_user:$node_user $secrets/$file"
  elif [ "$mode" != "400" ] && [ "$mode" != "600" ]; then bad "$file is mode $mode. The node refuses a key file that anyone but its owner can read: chmod 400 $secrets/$file"
  else ok "$file belongs to the node's user and to nobody else"; fi
done
if [ -f "$secrets/node_keystore" ]; then
  # A key file names its account in its "address" field.
  if ! keyfile="$(cat "$secrets/node_keystore" 2>/dev/null)"; then
    warn "node_keystore cannot be read by this user, so whether it is the key of REDEMPTION_WALLET was not checked; run this with sudo"
  elif echo "$keyfile" | grep -qiF "\"${REDEMPTION_WALLET#0x}\""; then
    ok "node_keystore is the key of REDEMPTION_WALLET ($REDEMPTION_WALLET)"
  else
    bad "node_keystore is not the key of REDEMPTION_WALLET ($REDEMPTION_WALLET): the pool service would count as this region's pot what some other wallet redeemed, which is nothing"
  fi
fi
if [ -f "$secrets/node_keystore_password" ] && password="$(cat "$secrets/node_keystore_password" 2>/dev/null; echo .)" ; then
  case "$password" in *$'\n'.) warn "node_keystore_password ends with a newline, which the node takes as part of the password. That is right only if the key was made with it; a key made with livepeer chain account create and this same file was" ;; esac
fi
for gone in orch_secret orch_eth_password orch_keystore; do
  [ -e "$secrets/$gone" ] && warn "$gone is a secret of the go-livepeer orchestrator and is no longer read"
done

section "The Ethereum node (ETH_RPC_URL)"
if ! command -v curl >/dev/null 2>&1; then
  warn "curl is not installed, so the Ethereum node was not asked anything"
elif [ -z "${ETH_RPC_URL:-}" ]; then
  :
else
  chain="$(rpc eth_chainId '[]' | tr -d '"')"
  [ "$(rpc_url)" = "$ETH_RPC_URL" ] || ok "its name is a container's on ${TRAEFIK_NETWORK}, where the node and the pool service will find it"
  if [ -z "$chain" ]; then
    bad "the Ethereum node does not answer: nothing can be paid, redeemed or read without it"
  else
    if [ "$((chain))" = "${CHAIN_ID:-42161}" ]; then ok "it is on chain ${CHAIN_ID:-42161}"; else bad "it is on chain $((chain)), and CHAIN_ID is ${CHAIN_ID:-42161}"; fi
    final="$(rpc eth_getBlockByNumber '["finalized",false]' | sed -n 's/.*"number":"\(0x[0-9a-f]*\)".*/\1/p')"
    if [ -n "$final" ]; then
      ok "it knows the finalized block ($((final))), which the node settles redemptions by and the pool service reads the pot up to"
      from="$(printf '0x%x' $((final - 9999)))"
      # NewRound of the RoundsManager: about one a day, so the answer is short.
      if [ -n "$(rpc eth_getLogs "[{\"fromBlock\":\"$from\",\"toBlock\":\"$final\",\"topics\":[\"0x22f2fc17c5daf07db2379b3a03a8ef20a183f761097a58fce219c8a14619e786\"]}]")" ]; then
        ok "it searches the logs of 10,000 blocks in one request"
      else
        warn "it did not answer a search of the logs of 10,000 blocks. The pool service asks for fewer when refused, and reads the pot more slowly; a node that searches no logs at all leaves every payout window waiting"
      fi
    else
      bad "it does not know the \"finalized\" block: livepeer/node cannot settle a redemption with it, and the pool service cannot read the pot"
    fi
    # The ticket against what redeeming one costs today. The node redeems
    # nothing whose face value is not above its gas limit times its fee cap,
    # and a ticket not redeemed within two rounds is lost.
    gasprice="$(rpc eth_gasPrice '[]' | tr -d '"')"
    if [ -n "$gasprice" ] && [ -n "${TICKET_FACE_VALUE:-}" ] && [ -n "${TICKET_WIN_PROB:-}" ] && command -v python3 >/dev/null 2>&1; then
      python3 - "$TICKET_FACE_VALUE" "$TICKET_WIN_PROB" "$((gasprice))" <<'PY' | while IFS='|' read -r kind text; do case "$kind" in ok) ok "$text" ;; warn) warn "$text" ;; *) bad "$text" ;; esac; done
import sys
face, prob, gas_price = (int(a) for a in sys.argv[1:4])
whole = 2**256 - 1
cost = 200_000 * gas_price            # a redemption uses about 190,000 gas
if prob >= whole:
    print("bad|TICKET_WIN_PROB must be less than 2^256 - 1")
    sys.exit()
times = face / cost
if times <= 3:
    print(f"bad|TICKET_FACE_VALUE ({face} wei) is {times:.1f} times what redeeming a ticket costs at today's gas price ({cost} wei): the node will not redeem such a ticket, and it is lost")
elif times < 20:
    print(f"warn|TICKET_FACE_VALUE is {times:.0f} times what redeeming a ticket costs today ({cost} wei): gas takes {100/times:.0f}% of every win, and a rise in gas of {times/3:.0f} times stops redemptions")
else:
    print(f"ok|a winning ticket pays {times:.0f} times what redeeming it costs at today's gas price")
worth = face * prob // whole
print(f"ok|a ticket wins 1 time in {whole // prob} and is worth {worth} wei on average: the least a customer pays for a session")
if worth > 3_000_000_000_000:
    print(f"warn|a ticket is worth {worth} wei on average, more than a livepeer signer accepts unless told to (MaxTicketEV, 3000000000000 wei): every gateway has to raise its limit")
PY
    fi
    if is_address "${REDEMPTION_WALLET:-}" && [ "$REDEMPTION_WALLET" != "$zero" ]; then
      balance="$(rpc eth_getBalance "[\"$REDEMPTION_WALLET\",\"latest\"]" | tr -d '"')"
      case "$balance" in
        "") warn "the redemption wallet's balance could not be read" ;;
        0x0) bad "the redemption wallet ($REDEMPTION_WALLET) holds no ETH: it pays the gas of every redemption, and without it no ticket is ever redeemed" ;;
        *) ok "the redemption wallet holds ETH for gas ($balance wei, in hex)" ;;
      esac
    fi
  fi
fi

section "What this region would create"
if rendered="$(docker compose config 2>&1)"; then
  ok "the compose file is valid with these settings"
  if echo "$rendered" | grep -q 'published:'; then bad "a service publishes a port on the host"; else ok "no port is published on the host: everything arrives through Traefik"; fi
else
  bad "docker compose config fails: $(echo "$rendered" | tail -1)"
fi
if [ -n "$(docker ps -a -q --filter "label=com.docker.compose.project=$project")" ]; then
  warn "containers of project $project already exist: this region has been started here before"
else
  ok "no project called $project exists yet"
fi
if docker volume inspect "${project}_orchestrator" >/dev/null 2>&1; then
  warn "volume ${project}_orchestrator is the go-livepeer orchestrator's, which these files do not use. It holds that orchestrator's winning tickets not yet redeemed: see that it has none before removing it"
fi
for volume in redpanda node openpool; do
  docker volume inspect "${project}_$volume" >/dev/null 2>&1 && warn "volume ${project}_$volume already exists and will be used, with what it holds"
done

section "Traefik"
if docker network inspect "${TRAEFIK_NETWORK:-}" >/dev/null 2>&1; then
  ok "network ${TRAEFIK_NETWORK} exists"
  traefik="$(docker ps --filter "network=${TRAEFIK_NETWORK}" --format '{{.Names}} {{.Image}}' | grep -i traefik | head -1)"
  if [ -n "$traefik" ]; then ok "Traefik is on it: $traefik"; else warn "no running container on ${TRAEFIK_NETWORK} looks like Traefik"; fi
else
  bad "network ${TRAEFIK_NETWORK:-(unset)} does not exist: it is the one your Traefik watches"
fi
used_resolvers="$(for c in $others; do labels_of "$c"; done | sed -n 's/.*certresolver = //p' | sort -u | tr '\n' ' ')"
used_entrypoints="$(for c in $others; do labels_of "$c"; done | sed -n 's/.*entrypoints = //p' | sort -u | tr '\n' ' ')"
if [ -n "$used_resolvers" ]; then
  case " $used_resolvers" in *" ${TRAEFIK_CERTRESOLVER:-} "*) ok "certificate resolver ${TRAEFIK_CERTRESOLVER} is the one other services here use" ;;
    *) warn "certificate resolver ${TRAEFIK_CERTRESOLVER:-(unset)} is not one other services here use ($used_resolvers)" ;; esac
fi
# A resolver that is named but cannot issue leaves Traefik serving its own
# self-signed certificate. Ask it for a name another service here has.
if [ -n "${traefik:-}" ] && command -v openssl >/dev/null 2>&1; then
  traefik_ip="$(docker inspect -f "{{(index .NetworkSettings.Networks \"${TRAEFIK_NETWORK}\").IPAddress}}" "${traefik%% *}" 2>/dev/null)"
  known="$(for c in $others; do labels_of "$c"; done | grep -E '^traefik\.http\.routers\..*\.rule = ' | grep -o 'Host(`[^`]*`)' | head -1 | cut -d'`' -f2)"
  if [ -n "$traefik_ip" ] && [ -n "$known" ]; then
    issuer="$(echo | timeout 10 openssl s_client -connect "$traefik_ip:443" -servername "$known" 2>/dev/null | openssl x509 -noout -issuer 2>/dev/null)"
    case "$issuer" in
      *"TRAEFIK DEFAULT CERT"*) warn "Traefik answers for $known with its own self-signed certificate, so it is not issuing certificates. Browsers will refuse ${POOL_API_HOST:-the pool API} unless a proxy that accepts that certificate, such as Cloudflare's, is in front of it" ;;
      "") ;;
      *) ok "Traefik serves an issued certificate for $known" ;;
    esac
  fi
fi
if [ -n "$used_entrypoints" ]; then
  case " $used_entrypoints" in *" ${TRAEFIK_ENTRYPOINT:-} "*) ok "entrypoint ${TRAEFIK_ENTRYPOINT} is the one other services here use" ;;
    *) warn "entrypoint ${TRAEFIK_ENTRYPOINT:-(unset)} is not one other services here use ($used_entrypoints)" ;; esac
fi

section "Names already taken on this host"
clash=0
for c in $others; do
  mine="$(labels_of "$c")"
  for name in "openpool-orch-${REGION_ID:-}" "openpool-edge-${REGION_ID:-}" "openpool-api-${REGION_ID:-}"; do
    if echo "$mine" | grep -q "\.\(routers\|services\|middlewares\)\.$name\."; then bad "container $c already defines a Traefik router or service called $name"; clash=1; fi
  done
  for host in "${ORCH_HOST:-}" "${POOL_API_HOST:-}"; do
    if [ -n "$host" ] && echo "$mine" | grep -qF "\`$host\`"; then bad "container $c already has a Traefik rule for $host: two routers for one name fight over it"; clash=1; fi
  done
  # A TCP router is asked before any HTTP router: one for every name, or for
  # the orchestrator's, takes its connections before these files' routers see them.
  if echo "$mine" | grep -q 'HostSNI(`\*`)'; then warn "container $c has a TCP router for every name (HostSNI(\`*\`)) and may take the orchestrator's connections"; fi
  # The pool service counts as this region's pot what this wallet redeemed.
  # Another node sending from it redeems for someone else, and each is counted here.
  if is_address "${REDEMPTION_WALLET:-}" && [ "$REDEMPTION_WALLET" != "$zero" ] \
    && docker inspect -f '{{json .Args}}{{json .Config.Env}}{{json .Config.Cmd}}' "$c" | grep -qiF "${REDEMPTION_WALLET#0x}"; then
    bad "container $c is also started with $REDEMPTION_WALLET. A region's redemption wallet is its own: what another node redeems from it would be counted in this region's pot"
  elif key="$(holds_key "$c")" && [ -n "$key" ]; then
    bad "container $c also has the key of $REDEMPTION_WALLET ($key). A region's redemption wallet is its own: what another node redeems from it would be counted in this region's pot"
  fi
done
# The same, for this region's own containers from before: the go-livepeer
# orchestrator these files replace has a TCP router for the orchestrator's name.
for c in $(docker ps -a -q --filter "label=com.docker.compose.project=$project"); do
  if labels_of "$c" | grep -q "^traefik\.tcp\.routers\..*HostSNI(\`${ORCH_HOST:-}\`)"; then
    warn "this region's container $(docker inspect -f '{{.Name}}' "$c" | tr -d /) has a TCP router for ${ORCH_HOST}: it is the go-livepeer orchestrator, and while it runs it takes every connection to that name. docker compose up -d --remove-orphans removes it"
  fi
done
[ "$clash" = 0 ] && ok "no other container uses this region's router names or hostnames"

section "The inner network ($subnet)"
to_int() { local IFS=.; read -r a b c d <<<"$1"; echo $(( (a << 24) + (b << 16) + (c << 8) + d )); }
overlaps() { # two CIDRs
  local a="${1%/*}" am="${1#*/}" b="${2%/*}" bm="${2#*/}" m
  m=$(( am < bm ? am : bm ))
  [ $(( $(to_int "$a") >> (32 - m) )) -eq $(( $(to_int "$b") >> (32 - m) )) ]
}
taken=0
for network in $(docker network ls --format '{{.Name}}'); do
  [ "$network" = "${project}_inner" ] && continue
  for other in $(docker network inspect -f '{{range .IPAM.Config}}{{.Subnet}} {{end}}' "$network"); do
    case "$other" in *:*) continue ;; esac
    if overlaps "$subnet" "$other"; then bad "$subnet overlaps network $network ($other): set INNER_SUBNET, NODE_INNER_IP and EDGE_INNER_IP to a free range"; taken=1; fi
  done
done
[ "$taken" = 0 ] && ok "$subnet overlaps no existing Docker network"
for name in NODE_INNER_IP EDGE_INNER_IP; do
  default=172.31.250.10; [ "$name" = EDGE_INNER_IP ] && default=172.31.250.11
  case "${!name:-$default}" in "${subnet%.*}".*) ok "$name (${!name:-$default}) is in it" ;; *) bad "$name (${!name:-$default}) is not an address in $subnet" ;; esac
done
[ "${NODE_INNER_IP:-172.31.250.10}" != "${EDGE_INNER_IP:-172.31.250.11}" ] || bad "NODE_INNER_IP and EDGE_INNER_IP are the same address"

section "Names and images"
mine_addresses=" $(hostname -I 2>/dev/null) "
for host in "${ORCH_HOST:-}" "${POOL_API_HOST:-}"; do
  [ -n "$host" ] || continue
  address="$(getent ahostsv4 "$host" 2>/dev/null | awk 'NR==1{print $1}')"
  if [ -z "$address" ]; then bad "$host does not resolve yet"
  elif [[ "$mine_addresses" == *" $address "* ]]; then ok "$host resolves to this host ($address)"
  else warn "$host resolves to $address, which is not an address of this host. That is right if a proxy is in front of it"; fi
done
for image in "${NODE_IMAGE:-}" "${EDGE_IMAGE:-}" "${OPENPOOL_IMAGE:-}" "${REDPANDA_IMAGE:-}" "${AGENT_IMAGE:-}" "${TUNNEL_IMAGE:-}"; do
  [ -n "$image" ] || continue
  if docker image inspect "$image" >/dev/null 2>&1 || docker manifest inspect "$image" >/dev/null 2>&1; then ok "$image can be had"
  else bad "$image is not in its registry (or needs a login this host does not have)"; fi
done

printf '\n%s problem(s), %s warning(s). Nothing was started or changed.\n' "$problems" "$warnings"
[ "$problems" = 0 ]
