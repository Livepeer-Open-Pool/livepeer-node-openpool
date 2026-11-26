package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/crypto"
	"github.com/stretchr/testify/require"
)

// finalityProxyScript is finalityProxy as a container can run it: the
// region's services reach the devnet from inside Docker, by a container's
// name, as the region in production reaches its Ethereum node.
const finalityProxyScript = `
import http.server, urllib.request, urllib.error
class H(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("content-length", 0)))
        for tag in (b'"finalized"', b'"safe"'):
            body = body.replace(tag, b'"latest"')
        req = urllib.request.Request("http://openpool-e2e-devnet:8545", data=body, headers={"content-type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=30) as r:
                out, code = r.read(), r.status
        except urllib.error.HTTPError as e:
            out, code = e.read(), e.code
        self.send_response(code)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(out)))
        self.end_headers()
        self.wfile.write(out)
    def log_message(self, *a):
        pass
http.server.ThreadingHTTPServer(("0.0.0.0", 8545), H).serve_forever()
`

// TestRegionOnChain starts deploy/region as it is deployed, on-chain, with
// nothing overridden but which chain it is on, and takes a paid request
// through it to a member's payout.
//
// TestOpenPool shows the money with each program started by hand;
// TestRegionFiles shows the files with no chain. This is the two together,
// which is what production is: livepeer/node started by the compose file's
// own command with a redemption wallet from a secret file, the edge reading
// the round from the node's metrics on the inner network, the pool service
// reading the pot and paying from inside its container, and all of them
// reaching their Ethereum node as another container, by name.
//
//	Traefik                     with a certificate an authority made for the run signed
//	a Livepeer devnet           the protocol's contracts, reached by the services as a container
//	deploy/region               docker-compose.yml alone, with .env naming the devnet
//	a customer's signer         livepeer/node's image, finding the orchestrator by its name through Traefik
//	a member's machine          an app and this repository's tunnel image
//
//	./e2e.sh region-chain        (or: OPENPOOL_E2E_REGION_CHAIN=1 go test ./test/e2e -run TestRegionOnChain -v -timeout 30m)
func TestRegionOnChain(t *testing.T) {
	if os.Getenv("OPENPOOL_E2E_REGION_CHAIN") == "" {
		t.Skip("set OPENPOOL_E2E_REGION_CHAIN=1, or run ./e2e.sh region-chain, to start deploy/region on-chain on this machine")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h := newHarness(t)
	root := h.repoRoot()
	const (
		appName              = "echo"
		devnetPort           = 18547
		signerPort           = 18939
		weiPerUSD            = "1000000000000000"
		ticketValue          = "10000000000000000" // 0.01 ETH
		allButSure           = "115792089237316195423570985008687907853269984665640564039457584007913129639934"
		rpcInside            = "http://openpool-e2e-rpc:8545"
		nodeImage            = "livepeer/node:" + "v1.0.10"
		innerSubnet, node, e = "172.31.253.0/24", "172.31.253.10", "172.31.253.11"
	)
	version, err := os.ReadFile(filepath.Join(root, "NODE_VERSION"))
	require.NoError(t, err)
	require.Equal(t, strings.TrimPrefix(nodeImage, "livepeer/node:"), strings.TrimSpace(string(version)), "the node's image and NODE_VERSION are the same release")

	h.step("building the images, starting Traefik and the devnet")
	h.docker("build", "-q", "-f", filepath.Join(root, "docker/Dockerfile"), "-t", "openpool:e2e-region", root)
	h.docker("build", "-q", "-f", filepath.Join(root, "docker/Dockerfile.edge"), "-t", "openpool-edge:e2e-region", root)
	h.docker("build", "-q", "-f", filepath.Join(root, "docker/Dockerfile.runner-tunnel"), "-t", "openpool-tunnel:e2e-region", root)
	for _, image := range []string{regionEchoImage, nodeImage, devnetImage, "python:3.12-alpine", "alpine"} {
		h.docker("pull", "-q", image)
	}
	signed := h.startTraefik()
	h.container("openpool-e2e-devnet", "--network", regionTraefikNetwork, "-p", fmt.Sprintf("127.0.0.1:%d:8545", devnetPort), devnetImage)
	h.container("openpool-e2e-rpc", "--network", regionTraefikNetwork, "python:3.12-alpine", "python", "-c", finalityProxyScript)
	chain := h.dialChain(fmt.Sprintf("http://127.0.0.1:%d", devnetPort))
	chain.keepRounds(ctx)

	h.step("making the accounts and registering the orchestrator on-chain")
	orch := h.newWallet(chain, "orchestrator", ether(5))
	nodeWallet := h.newWallet(chain, "node", ether(5))
	signer := h.newWallet(chain, "signer", ether(5))
	payout := h.newWallet(chain, "payout", ether(5))
	member, err := crypto.GenerateKey()
	require.NoError(t, err)
	memberAddress := crypto.PubkeyToAddress(member.PublicKey)
	h.registerOrchestrator(chain, orch)
	h.fundTickets(chain, signer, ether(1), ether(1))
	read := func(path string) string {
		t.Helper()
		content, err := os.ReadFile(path)
		require.NoError(t, err)
		return string(content)
	}
	// What livepeer/node reads a key from must belong to its user, 65532 in
	// its container, and to nobody else. Whatever Docker this is, a
	// container can say so.
	nodeOwns := func(dir string, files ...string) {
		t.Helper()
		h.docker(append([]string{"run", "--rm", "-v", dir + ":/s", "alpine", "sh", "-c", `cd /s && chown 65532:65532 "$@" && chmod 400 "$@"`, "sh"}, files...)...)
	}

	// The region's directory: the compose file as it is in the repository,
	// and .env.example filled in. Nothing overrides the file; what says this
	// is a devnet and not Arbitrum One is in .env, and three settings the
	// node takes from its environment because only Arbitrum One has defaults
	// for them.
	h.step("starting the region from deploy/region, on-chain")
	example, err := os.ReadFile(filepath.Join(root, "deploy/region/.env.example"))
	require.NoError(t, err)
	env := h.fillEnv(string(example), map[string]string{
		"REGION_ID": "e2echain", "REGION_NAME": "On-chain", "NODE_IMAGE": nodeImage,
		"EDGE_IMAGE": "openpool-edge:e2e-region", "OPENPOOL_IMAGE": "openpool:e2e-region", "REDPANDA_IMAGE": redpandaImage,
		"TUNNEL_IMAGE": "tztcloud/livepeer-runner-tunnel@sha256:" + strings.Repeat("0123456789abcdef", 4),
		"ORCH_HOST":    regionOrchHost, "POOL_API_HOST": regionAPIHost, "TRAEFIK_NETWORK": regionTraefikNetwork,
		"ADMIN_EMAIL": regionAdminEmail, "KAFKA_TOPIC": "openpool-e2echain",
		"LIVEPEER_NETWORK": "devnet", "CHAIN_ID": chain.id.String(), "ETH_RPC_URL": rpcInside,
		"ORCH_ADDRESS": orch.address.Hex(), "REDEMPTION_WALLET": nodeWallet.address.Hex(),
		"TICKET_FACE_VALUE": ticketValue, "TICKET_WIN_PROB": allButSure,
	}) + "\nINNER_SUBNET=" + innerSubnet + "\nNODE_INNER_IP=" + node + "\nEDGE_INNER_IP=" + e + "\n"
	override := filepath.Join(h.dir, "devnet.override.yml")
	require.NoError(t, os.WriteFile(override, []byte(fmt.Sprintf(`# Which chain this is, for a chain that is not Arbitrum One, and the
# shorter waits of a run that lasts minutes.
services:
  node:
    environment:
      LIVEPEER_ORCHESTRATOR_CHAIN_ID: %q
      LIVEPEER_ORCHESTRATOR_CONTROLLER_ADDRESS: %q
      LIVEPEER_ORCHESTRATOR_WEI_PER_USD: %q
  openpool:
    environment:
      OPENPOOL_CONTROLLER_ADDRESS: %q
      OPENPOOL_RECONCILE_INTERVAL: 1s
      OPENPOOL_PAYOUT_INTERVAL: 15s
      OPENPOOL_SETTLE_DELAY: 3s
`, chain.id.String(), chain.controller.Hex(), weiPerUSD, chain.controller.Hex())), 0o644)) //nolint:gosec // a compose file
	region := h.newComposeDir("region", []string{filepath.Join(root, "deploy/region/docker-compose.yml"), override}, env, map[string]string{
		"pool_secret": "the-pool-secret-of-the-on-chain-run", "session_secret": "a-session-signing-secret-for-the-on-chain-run",
		"bootstrap_secret": "the-bootstrap-secret-of-the-on-chain-run", "resend_api_key": "",
		"node_keystore": read(nodeWallet.keystore), "node_keystore_password": keystorePassword,
		"payout_keystore": read(payout.keystore), "payout_password": keystorePassword,
	})
	nodeOwns(filepath.Join(region.dir, "secrets"), "node_keystore", "node_keystore_password")
	region.keepLogs("region", "node", "edge", "openpool")
	t.Cleanup(func() { _ = region.command("down", "--volumes", "--remove-orphans").Run() })
	region.run("up", "-d")
	h.eventually("redpanda, the node, the edge and the pool service to be healthy", 3*time.Minute, func() bool { return region.healthy() == 4 })
	pool := &poolClient{t: t, base: "https://" + regionAPIHost + "/v1"}
	h.eventually("the pool service, by its name", time.Minute, func() bool { return h.status("https://"+regionAPIHost+"/healthz") == 200 })

	// The operator is quick: the first payout window opens on the pool
	// service's first payout pass, with the window length in force then.
	h.step("the operator sets the pool up, and a member joins")
	admin := h.operatorSignIn(pool, func() string { return region.logs("openpool") })
	pool.call("PUT", "/admin/settings", admin, map[string]any{"window_rounds": 2, "test_interval_seconds": 30}, nil)
	var gpu, app struct{ ID string }
	pool.call("POST", "/admin/gpus", admin, map[string]any{"name": "NVIDIA GeForce RTX 4090", "vram_mb": 24564}, &gpu)
	pool.call("POST", "/admin/apps", admin, map[string]any{
		"name": appName, "mode": "single-shot", "price": map[string]string{"price": "0.01", "unit": "fixed"}, "required_version": "1.0.0",
		"container":     map[string]any{"image": "mendhak/http-https-echo@sha256:" + strings.Repeat("0123456789abcdef", 4), "port": 8080, "health_path": "/", "no_gpu": true},
		"eligible_gpus": []string{gpu.ID}, "default_capacity": 2, "max_capacity": 2,
		"test":        map[string]any{"method": "GET", "path": "/are-you-there", "expect_status": 200, "expect_contains": []string{"/are-you-there"}, "timeout_ms": 10000},
		"description": "Answers with what it was asked.",
	}, &app)
	pool.call("POST", "/admin/terms", admin, map[string]string{"scope": "global", "body": "Be good."}, nil)
	memberToken := pool.walletSignIn(member, "app.open-pool.com")
	draft := map[string]any{"display_name": "Alice", "machines": []map[string]any{{"label": "box-1", "gpus": []map[string]any{{"gpu_id": gpu.ID, "count": 1}}}}}
	var toSign struct{ Message string }
	pool.call("POST", "/applications/message", memberToken, draft, &toSign)
	draft["signature"] = personalSign(t, member, toSign.Message)
	var application struct{ ID string }
	pool.call("POST", "/applications", memberToken, draft, &application)
	pool.call("POST", "/admin/applications/"+application.ID+"/approve", admin, map[string]any{
		"machines": []map[string]any{{"machine": 0, "assignments": []map[string]any{{"app_id": app.ID}}}},
	}, nil)
	var machines struct{ Machines []struct{ ID string } }
	pool.call("GET", "/me/machines", memberToken, nil, &machines)
	var credential struct{ Secret string }
	pool.call("POST", "/me/machines/"+machines.Machines[0].ID+"/credential", memberToken, nil, &credential)
	h.memberMachine("openpool-tunnel:e2e-region", signed.caFile, credential.Secret, appName)
	runner := h.activeRunner(pool, memberToken)

	// The customer's signer: livepeer/node's own image, given the
	// orchestrator's name, which it reaches through Traefik and checks.
	h.step("starting the customer's signer")
	signerDir := filepath.Join(h.dir, "signer-files")
	require.NoError(t, os.MkdirAll(signerDir, 0o755))
	for name, content := range map[string]string{"keystore": read(signer.keystore), "password": keystorePassword, "ca.pem": read(signed.caFile)} {
		require.NoError(t, os.WriteFile(filepath.Join(signerDir, name), []byte(content), 0o644)) //nolint:gosec // made for this run; the key and password are closed just below
	}
	nodeOwns(signerDir, "keystore", "password")
	subnet := h.dockerOutput("network", "inspect", "-f", "{{(index .IPAM.Config 0).Subnet}}", regionTraefikNetwork)
	h.container("openpool-e2e-signer", "--network", regionTraefikNetwork, "-p", fmt.Sprintf("127.0.0.1:%d:8937", signerPort),
		"-v", signerDir+":/s:ro", "-e", "SSL_CERT_FILE=/s/ca.pem", "-e", "LIVEPEER_SIGNER_RPC_URL="+rpcInside, nodeImage,
		"signer", "--config=", "--network=devnet", "--chain-id="+chain.id.String(), "--controller-address="+chain.controller.Hex(), "--wei-per-usd="+weiPerUSD,
		"--listen=unsafe@0.0.0.0:8937", "--metrics-listen=unsafe@0.0.0.0:8938", "--keystore-file=/s/keystore", "--keystore-password-file=/s/password",
		"--orchestrators=https://"+regionOrchHost, "--discovery-grants="+subnet, "--discovery-refresh-interval=2s",
		"--max-fixed-price=1", "--max-hourly-price=36", "--max-ticket-ev="+ticketValue, "--max-batch-ev="+ticketValue)
	// The signer is not behind Traefik: these calls go straight to it.
	direct := &http.Client{Timeout: 30 * time.Second, Transport: &http.Transport{}}
	signerURL := fmt.Sprintf("http://127.0.0.1:%d", signerPort)
	appURL := "https://" + regionOrchHost + "/apps/" + runner + "/app"
	h.eventually("the signer to list the member's runner at the orchestrator's name", 2*time.Minute, func() bool {
		res, err := direct.Get(signerURL + "/discover-orchestrators?app=" + appName)
		if err != nil {
			return false
		}
		defer res.Body.Close()
		listed, _ := io.ReadAll(res.Body)
		return res.StatusCode == http.StatusOK && strings.Contains(string(listed), `"`+appURL+`"`)
	})

	// As in TestOpenPool: the request is made halfway into the first round
	// of a two-round window, so that the ticket's redemption, some forty
	// blocks later, falls well inside the window's second round.
	h.step("a customer pays for a request")
	type window struct {
		ID, Status            string
		FirstRound, LastRound int64
		PotWei                string
	}
	windows := func() []window {
		var listed struct {
			Batches []struct {
				ID, Status string
				FirstRound int64  `json:"first_round"`
				LastRound  int64  `json:"last_round"`
				PotWei     string `json:"pot_wei"`
			}
		}
		pool.call("GET", "/admin/batches", admin, nil, &listed)
		out := make([]window, 0, len(listed.Batches))
		for _, b := range listed.Batches {
			out = append(out, window{b.ID, b.Status, b.FirstRound, b.LastRound, b.PotWei})
		}
		return out
	}
	h.eventually("halfway into the first round of a payout window", 8*time.Minute, func() bool {
		now := chain.round()
		into := now.block - now.started
		if into < now.length/2 || into > now.length*2/3 {
			return false
		}
		for _, w := range windows() {
			if w.Status == "open" && w.FirstRound == now.initialized && w.LastRound == w.FirstRound+1 {
				return true
			}
		}
		return false
	})
	request := func(headers map[string]string) (int, []byte) {
		t.Helper()
		req, err := http.NewRequest("POST", appURL+"/hello", strings.NewReader(`{"prompt":"hi"}`))
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/json")
		for name, value := range headers {
			req.Header.Set(name, value)
		}
		res, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		defer res.Body.Close()
		body, _ := io.ReadAll(res.Body)
		return res.StatusCode, body
	}
	status, body := request(map[string]string{"Livepeer-Payer-Address": signer.address.Hex()})
	require.Equal(t, http.StatusPaymentRequired, status, string(body))
	var challenge struct {
		PaymentParams string `json:"payment_params"`
		ManifestID    string `json:"manifest_id"`
	}
	require.NoError(t, json.Unmarshal(body, &challenge))
	paymentRequest, err := json.Marshal(map[string]any{"orchestrator": challenge.PaymentParams, "ManifestID": challenge.ManifestID, "app": appName, "type": "fixed"})
	require.NoError(t, err)
	paymentRes, err := direct.Post(signerURL+"/generate-live-payment", "application/json", bytes.NewReader(paymentRequest))
	require.NoError(t, err)
	paymentBody, _ := io.ReadAll(paymentRes.Body)
	paymentRes.Body.Close()
	require.Equal(t, http.StatusOK, paymentRes.StatusCode, string(paymentBody))
	var payment struct{ Payment, SegCreds string }
	require.NoError(t, json.Unmarshal(paymentBody, &payment))
	status, body = request(map[string]string{"Livepeer-Payment": payment.Payment, "Livepeer-Segment": payment.SegCreds})
	require.Equal(t, http.StatusOK, status, string(body))
	require.Contains(t, string(body), `"prompt": "hi"`)

	// The edge measured the session at the node's price, with the round it
	// read from the node's metrics; the pool service read the node's
	// redemption from the chain; the window closes with it as its pot.
	h.step("the fee is booked, the redemption read from the chain, and the member paid")
	var earnings struct {
		Earnings []struct {
			Round  int64
			FeeWei string `json:"fee_wei"`
		}
	}
	h.eventually("the member's earnings", time.Minute, func() bool {
		pool.call("GET", "/me/earnings", memberToken, nil, &earnings)
		return len(earnings.Earnings) == 1 && earnings.Earnings[0].FeeWei == "10000000000000"
	})
	batch := func() window {
		for _, w := range windows() {
			if w.FirstRound <= earnings.Earnings[0].Round && earnings.Earnings[0].Round <= w.LastRound {
				return w
			}
		}
		t.Fatalf("no payout window holds round %d", earnings.Earnings[0].Round)
		return window{}
	}
	h.eventually("the pool service to read the redemption from the chain", 4*time.Minute, func() bool {
		return strings.Contains(region.logs("openpool"), "redemption read from the chain")
	})
	h.eventually("the payout window to close", 6*time.Minute, func() bool { return batch().Status != "open" })
	require.Equal(t, "ready", batch().Status)
	require.Equal(t, ticketValue, batch().PotWei, "the pot is the ticket the node redeemed from its own wallet")
	var wallet struct {
		Pot *struct {
			Round int64
			Error string
		}
	}
	pool.call("GET", "/admin/wallet", admin, nil, &wallet)
	require.NotNil(t, wallet.Pot, "the operator is shown how far the chain has been read")
	require.Empty(t, wallet.Pot.Error)
	require.Greater(t, wallet.Pot.Round, batch().LastRound)
	batchID := batch().ID
	pool.call("POST", "/admin/batches/"+batchID+"/approve", admin, nil, nil)
	var detail struct {
		Status string
		Items  []struct {
			AmountWei string `json:"amount_wei"`
			Status    string
			Error     string
		}
	}
	h.eventually("the payment to be confirmed on the chain", 4*time.Minute, func() bool {
		pool.call("GET", "/admin/batches/"+batchID, admin, nil, &detail)
		if len(detail.Items) == 1 && detail.Items[0].Error != "" {
			t.Fatalf("the payment failed: %s", detail.Items[0].Error)
		}
		return detail.Status == "sent"
	})
	require.Equal(t, "8500000000000000", detail.Items[0].AmountWei)
	require.Zero(t, chain.balance(memberAddress).Cmp(big.NewInt(8500000000000000)), "what the member's address holds is what the pool paid it")
	h.logf("paid: %s wei to %s, from deploy/region on-chain", detail.Items[0].AmountWei, memberAddress.Hex())
}
