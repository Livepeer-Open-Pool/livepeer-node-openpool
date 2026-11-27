// Package e2e runs a whole pool on one machine.
package e2e

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum"
	ethcommon "github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/stretchr/testify/require"
)

// redpandaImage is the Kafka the run starts.
const redpandaImage = "redpandadata/redpanda:v26.2.3"

// gatewaySDK is Livepeer's gateway SDK as published: what a customer's
// gateway is built on.
const gatewaySDK = "livepeer-gateway==1.0.0"

// TestOpenPool runs a whole pool on this machine and takes one member from
// signing up to being paid:
//
//	a Livepeer devnet           the protocol's contracts
//	livepeer/node               the released binary, unmodified, on-chain, with a redemption wallet of its own
//	openpool-edge               what members' machines connect to, beside the node
//	Kafka                       the edge's events, read by the pool service
//	the pool service            with a funded payout wallet, reading the pot from the chain
//	a member's machine          the agent's real image, which starts the app and its tunnel with Docker
//	a reverse proxy             HTTPS in front of the node, as an operator runs one
//	a customer                  a livepeer signer with a deposit, paying with real tickets
//	a gateway                   Livepeer's published gateway SDK, doing the same unchanged
//
// Nothing in it is stubbed: the member signs with a real key, the machine
// registers through the real tunnel, the pool's test of it goes through the
// edge, the customer finds the app through the signer and pays the node,
// the node redeems the ticket on the chain, the pool service reads that
// redemption from the chain, and the payout is a transaction the member's
// balance shows. Every certificate is checked.
//
// It needs Docker and uv, and takes several minutes, so it runs only when asked to:
//
//	./e2e.sh        (or: OPENPOOL_E2E=1 go test ./test/e2e -run TestOpenPool -v -timeout 30m)
func TestOpenPool(t *testing.T) {
	if os.Getenv("OPENPOOL_E2E") == "" {
		t.Skip("set OPENPOOL_E2E=1, or run ./e2e.sh, to run a whole pool on this machine")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h := newHarness(t)
	host := localIP()
	require.NotEqual(t, "127.0.0.1", host, "containers reach the edge and the pool service at this machine's own address, which must not be loopback")

	// What everything listens on.
	const (
		nodePort, nodeMetricsPort             = 18935, 18936
		nodePublicPort                        = 18443
		signerPort, signerMetricsPort         = 18937, 18938
		edgePort, edgeRunnerPort, edgeAdmPort = 18945, 18946, 18947
		poolPort, kafkaPort                   = 18090, 19092
		registryPort, devnetPort              = 15000, 18545
		poolSecret                            = "the-pool-secret-of-the-end-to-end-pool"
		bootstrapSecret                       = "the-bootstrap-secret-of-the-end-to-end-pool"
		adminEmail                            = "ops@open-pool.test"
		topic                                 = "openpool-e2e"
		appName                               = "echo"
	)
	nodeURL := fmt.Sprintf("http://127.0.0.1:%d", nodePort)             // the node's own listener, for the edge
	nodePublicURL := fmt.Sprintf("https://%s:%d", host, nodePublicPort) // what customers are given
	nodeMetrics := fmt.Sprintf("http://127.0.0.1:%d", nodeMetricsPort)
	signerURL := fmt.Sprintf("http://127.0.0.1:%d", signerPort)
	edgeURL := fmt.Sprintf("http://%s:%d", host, edgePort) // members' machines connect here
	edgeRunners := fmt.Sprintf("http://127.0.0.1:%d", edgeRunnerPort)
	edgeAdmin := fmt.Sprintf("http://127.0.0.1:%d", edgeAdmPort)
	poolURL := fmt.Sprintf("http://%s:%d", host, poolPort)

	h.step("building the pool service and the edge, fetching livepeer/node, building the agent and tunnel images")
	root := h.repoRoot()
	poolBin, edgeBin := filepath.Join(h.dir, "openpool"), filepath.Join(h.dir, "openpool-edge")
	h.run(root, "go", "build", "-o", poolBin, "./cmd/openpool")
	h.run(root, "go", "build", "-o", edgeBin, "./cmd/openpool-edge")
	livepeer := h.run(root, filepath.Join(root, "tools", "fetch-node.sh"))
	h.logf("livepeer/node: %s", h.run(root, livepeer, "version"))
	h.docker("build", "-q", "-f", filepath.Join(root, "docker/Dockerfile.agent"), "--build-arg", "VERSION=e2e", "-t", "openpool-agent:e2e", root)
	h.docker("build", "-q", "-f", filepath.Join(root, "docker/Dockerfile.runner-tunnel"), "-t", "openpool-tunnel:e2e", root)

	// An image is named by digest in what a machine is told to run, and a
	// digest comes from a registry: the tunnel is pushed to one started here.
	h.container("openpool-e2e-registry", "-p", fmt.Sprintf("127.0.0.1:%d:5000", registryPort), "registry:2")
	tunnelRepo := fmt.Sprintf("localhost:%d/livepeer-runner-tunnel", registryPort)
	h.docker("tag", "openpool-tunnel:e2e", tunnelRepo+":e2e")
	h.eventually("the registry to take the tunnel image", 30*time.Second, func() bool {
		return exec.Command("docker", "push", "-q", tunnelRepo+":e2e").Run() == nil
	})
	tunnelImage := h.digestOf(tunnelRepo+":e2e", tunnelRepo)
	h.docker("pull", "-q", "mendhak/http-https-echo:latest")
	echoImage := h.digestOf("mendhak/http-https-echo:latest", "mendhak/http-https-echo")
	// The gateway SDK is fetched now, so that starting it later takes a moment.
	gateway := []string{"run", "--no-project", "--python", "3.12", "--with", gatewaySDK, "python"}
	h.logf("gateway SDK: livepeer-gateway %s", h.run(root, "uv", append(gateway, "-c", `from importlib.metadata import version; print(version("livepeer-gateway"))`)...))

	h.step("starting Kafka and the Livepeer devnet")
	h.container("openpool-e2e-kafka", "-p", fmt.Sprintf("127.0.0.1:%d:%d", kafkaPort, kafkaPort), redpandaImage,
		"redpanda", "start", "--mode", "dev-container", "--smp", "1",
		"--kafka-addr", fmt.Sprintf("PLAINTEXT://0.0.0.0:%d", kafkaPort), "--advertise-kafka-addr", fmt.Sprintf("PLAINTEXT://127.0.0.1:%d", kafkaPort))
	h.eventually("Kafka to take the topic", time.Minute, func() bool {
		return exec.Command("docker", "exec", "openpool-e2e-kafka", "rpk", "topic", "create", topic, "--brokers", fmt.Sprintf("127.0.0.1:%d", kafkaPort)).Run() == nil
	})
	h.container("openpool-e2e-devnet", "-p", fmt.Sprintf("127.0.0.1:%d:8545", devnetPort), devnetImage)
	rpcURL := finalityProxy(t, fmt.Sprintf("http://127.0.0.1:%d", devnetPort))
	chain := h.dialChain(rpcURL)
	chain.keepRounds(ctx)
	h.logf("devnet: chain %s, Controller %s, a round is %d blocks", chain.id, chain.controller.Hex(), chain.round().length)

	// Five accounts. The orchestrator's is the one registered on-chain, and
	// no program here holds its key: the node redeems for it from a wallet of
	// its own, which is how the pool service knows the node's redemptions
	// from any other's. The member's is never funded: what it holds at the
	// end is what the pool paid it.
	h.step("making the accounts and registering the orchestrator on-chain")
	orch := h.newWallet(chain, "orchestrator", ether(5))
	nodeWallet := h.newWallet(chain, "node", ether(5))
	signer := h.newWallet(chain, "signer", ether(5))
	payout := h.newWallet(chain, "payout", ether(5))
	member, err := crypto.GenerateKey()
	require.NoError(t, err)
	memberAddress := crypto.PubkeyToAddress(member.PublicKey)
	require.Zero(t, chain.balance(memberAddress).Sign())
	h.registerOrchestrator(chain, orch)
	h.fundTickets(chain, signer, ether(1), ether(1))

	// Prices are in US dollars and the devnet has no price feed, so both
	// sides are told one: a thousand dollars an ETH. A ticket all but always
	// wins: one paid request is then one redeemed ticket, and the test does
	// not wait on luck.
	const (
		weiPerUSD   = "1000000000000000"
		ticketValue = "10000000000000000" // 0.01 ETH
		allButSure  = "115792089237316195423570985008687907853269984665640564039457584007913129639934"
	)
	password := h.file("secrets/keystore-password", keystorePassword)
	rpcFile := h.file("secrets/rpc-url", rpcURL)
	onChain := fmt.Sprintf("Network = \"devnet\"\nChainID = %s\nController = %q\nRPCURLFile = %q\nKeystorePasswordFile = %q\nWeiPerUSD = %q\n",
		chain.id, chain.controller.Hex(), rpcFile, password, weiPerUSD)

	// The node serves plain HTTP on loopback and says its address is the
	// HTTPS one in front of it, as livepeer/node's guide has an operator do.
	// It then answers only requests for that host: the proxy's, and the
	// edge's, which is told the address too.
	h.step("starting livepeer/node, on-chain, behind a reverse proxy")
	caFile, roots := h.tlsFront(host, nodePublicPort, nodeURL)
	trustRun := []string{"SSL_CERT_FILE=" + caFile}
	nodeConfig := h.file("node.toml", onChain+fmt.Sprintf(`
DataDir = %q
Listen = "127.0.0.1:%d"
MetricsListen = "127.0.0.1:%d"
ServiceURL = %q
BootstrapSecretFile = %q
HeartbeatInterval = "1s"
HeartbeatTTL = "10s"
RunnerGrants = ["127.0.0.1"]
KeystoreFile = %q
OrchestratorAddress = %q
TicketFaceValue = %q
TicketWinProb = %q
`, filepath.Join(h.dir, "node-data"), nodePort, nodeMetricsPort, nodePublicURL, h.file("secrets/bootstrap", bootstrapSecret),
		nodeWallet.keystore, orch.address.Hex(), ticketValue, allButSure))
	h.process("node", nil, livepeer, "orchestrator", "--config", nodeConfig)
	h.eventually("the node to be ready to take payments", 2*time.Minute, func() bool { return h.status(nodeMetrics+"/readyz") == 200 })

	h.step("starting the customer's signer")
	signerConfig := h.file("signer.toml", onChain+fmt.Sprintf(`
DataDir = %q
Listen = "127.0.0.1:%d"
MetricsListen = "127.0.0.1:%d"
KeystoreFile = %q
Orchestrators = [%q]
DiscoveryGrants = ["%s:%d"]
DiscoveryRefreshInterval = "2s"
MaxHourlyPrice = "36"
MaxFixedPrice = "1"
MaxTicketEV = %q
MaxBatchEV = %q
`, filepath.Join(h.dir, "signer-data"), signerPort, signerMetricsPort, signer.keystore, nodePublicURL, host, nodePublicPort, ticketValue, ticketValue))
	// The signer reads the node's discovery at its public address, and
	// trusts the run's certificate authority to do so.
	h.process("signer", trustRun, livepeer, "signer", "--config", signerConfig)
	h.eventually("the signer to be ready to pay", 2*time.Minute, func() bool {
		return h.status(fmt.Sprintf("http://127.0.0.1:%d/readyz", signerMetricsPort)) == 200
	})

	h.step("starting the pool service")
	poolLog := h.process("pool", []string{
		"OPENPOOL_REGION_ID=local", "OPENPOOL_REGION_NAME=Local",
		fmt.Sprintf("OPENPOOL_LISTEN=0.0.0.0:%d", poolPort), "OPENPOOL_PUBLIC_URL=" + poolURL,
		"OPENPOOL_DB_PATH=" + filepath.Join(h.dir, "openpool.db"), "OPENPOOL_COMPOSE_KEY_FILE=" + filepath.Join(h.dir, "compose.key"),
		// Members' tunnels connect to the edge; the pool service's commands
		// and tests go to the edge's listener for it alone.
		"OPENPOOL_ORCHESTRATOR_URL=" + edgeURL, "OPENPOOL_ORCHESTRATOR_CLI_URL=" + edgeAdmin, "OPENPOOL_ORCHESTRATOR_PROBE_URL=" + edgeAdmin,
		"OPENPOOL_POOL_SECRET=" + poolSecret, "OPENPOOL_SESSION_SECRET=a-session-signing-secret-for-the-end-to-end-pool",
		"OPENPOOL_SIGN_IN_DOMAINS=app.open-pool.test", "OPENPOOL_ADMIN_EMAIL=" + adminEmail,
		"OPENPOOL_TUNNEL_IMAGE=" + tunnelImage, "OPENPOOL_AGENT_IMAGE=openpool-agent:e2e",
		fmt.Sprintf("OPENPOOL_KAFKA_BROKERS=127.0.0.1:%d", kafkaPort), "OPENPOOL_KAFKA_TOPIC=" + topic,
		"OPENPOOL_ETH_RPC_URL=" + rpcURL, "OPENPOOL_CHAIN_ID=" + chain.id.String(),
		"OPENPOOL_PAYOUT_KEYSTORE=" + payout.keystore, "OPENPOOL_PAYOUT_PASSWORD=" + keystorePassword,
		// The pot: what the node's wallet redeemed for the orchestrator.
		"OPENPOOL_REDEMPTION_WALLET=" + nodeWallet.address.Hex(), "OPENPOOL_ORCHESTRATOR_ADDRESS=" + orch.address.Hex(),
		"OPENPOOL_CONTROLLER_ADDRESS=" + chain.controller.Hex(),
		"OPENPOOL_RECONCILE_INTERVAL=1s", "OPENPOOL_PAYOUT_INTERVAL=3s", "OPENPOOL_SETTLE_DELAY=3s",
	}, poolBin)
	pool := &poolClient{t: t, base: poolURL + "/v1"}
	h.eventually("the pool service", time.Minute, func() bool { return h.status(poolURL+"/healthz") == 200 })

	// The operator signs in with the emailed code, which a service with no
	// email configured writes to its log, and sets the pool up.
	h.step("the operator sets the pool up")
	pool.call("POST", "/auth/admin/code", "", map[string]string{"email": adminEmail}, nil)
	var code string
	h.eventually("the sign-in code", 30*time.Second, func() bool {
		match := regexp.MustCompile(`sign-in code written to the log instead.*code=(\d{6})`).FindStringSubmatch(poolLog())
		if match != nil {
			code = match[1]
		}
		return match != nil
	})
	var session struct{ Token string }
	pool.call("POST", "/auth/admin/verify", "", map[string]string{"email": adminEmail, "code": code}, &session)
	admin := session.Token
	// Payout windows of two rounds, which on the devnet is under two minutes.
	pool.call("PUT", "/admin/settings", admin, map[string]any{"window_rounds": 2, "test_interval_seconds": 30}, nil)
	var gpu, app struct{ ID string }
	pool.call("POST", "/admin/gpus", admin, map[string]any{"name": "NVIDIA GeForce RTX 4090", "vram_mb": 24564}, &gpu)
	pool.call("POST", "/admin/apps", admin, map[string]any{
		"name": appName, "mode": "single-shot", "price": map[string]string{"price": "0.01", "unit": "fixed"}, "required_version": "1.0.0",
		// A web server that answers with what it was asked: it stands in for a model server and needs no GPU.
		"container":        map[string]any{"image": echoImage, "port": 8080, "health_path": "/", "no_gpu": true},
		"eligible_gpus":    []string{gpu.ID},
		"default_capacity": 2, "max_capacity": 2,
		"test":        map[string]any{"method": "GET", "path": "/are-you-there", "expect_status": 200, "expect_contains": []string{"/are-you-there"}, "timeout_ms": 10000},
		"description": "Answers with what it was asked.",
		// What the app's runners declare to gateways. The pool fills in the
		// image and the revision; the $ is nobody's variable.
		"discovery": `{"deployment_revision":"{{revision}}","note":"costs $5","runtime":{"image":"{{image}}","name":"proxy"}}`,
	}, &app)
	pool.call("POST", "/admin/terms", admin, map[string]string{"scope": "global", "body": "Be good."}, nil)

	// The edge starts once the operator has set the window's length: the
	// pool service opens its first payout window when it first learns the
	// round, and it learns the round from the edge.
	h.step("starting the edge beside the node")
	h.process("edge", []string{
		fmt.Sprintf("OPENPOOL_EDGE_LISTEN=0.0.0.0:%d", edgePort), fmt.Sprintf("OPENPOOL_EDGE_RUNNER_LISTEN=127.0.0.1:%d", edgeRunnerPort),
		fmt.Sprintf("OPENPOOL_EDGE_ADMIN_LISTEN=127.0.0.1:%d", edgeAdmPort),
		"OPENPOOL_EDGE_PUBLIC_URL=" + edgeURL, "OPENPOOL_EDGE_RUNNER_URL=" + edgeRunners,
		"OPENPOOL_EDGE_ADMIT_URL=" + poolURL + "/v1/orchestrator/admit", "OPENPOOL_EDGE_POOL_SECRET=" + poolSecret,
		"OPENPOOL_EDGE_NODE_URL=" + nodeURL, "OPENPOOL_EDGE_NODE_PUBLIC_URL=" + nodePublicURL, "OPENPOOL_EDGE_BOOTSTRAP_SECRET=" + bootstrapSecret, "OPENPOOL_EDGE_NODE_METRICS_URL=" + nodeMetrics,
		"OPENPOOL_EDGE_ORCH_ADDRESS=" + orch.address.Hex(),
		fmt.Sprintf("OPENPOOL_EDGE_KAFKA_BROKERS=127.0.0.1:%d", kafkaPort), "OPENPOOL_EDGE_KAFKA_TOPIC=" + topic,
	}, edgeBin)
	h.eventually("the edge to say which round it is", time.Minute, func() bool { return h.status(edgeAdmin+"/currentRound") == 200 })

	// The member signs in with their wallet, applies, and is approved with
	// their machine assigned the app.
	h.step("a member signs up and is approved")
	memberToken := pool.walletSignIn(member, "app.open-pool.test")
	draft := map[string]any{"display_name": "Alice", "machines": []map[string]any{{"label": "box-1", "gpus": []map[string]any{{"gpu_id": gpu.ID, "count": 1}}}}}
	var toSign struct{ Message string }
	pool.call("POST", "/applications/message", memberToken, draft, &toSign)
	draft["signature"] = personalSign(t, member, toSign.Message)
	var application struct{ ID string }
	pool.call("POST", "/applications", memberToken, draft, &application)
	var approved struct{ ID string }
	pool.call("POST", "/admin/applications/"+application.ID+"/approve", admin, map[string]any{
		"machines": []map[string]any{{"machine": 0, "assignments": []map[string]any{{"app_id": app.ID}}}},
	}, &approved)
	var machines struct {
		Machines []struct {
			ID       string
			Reported *struct {
				AgentVersion string `json:"agent_version"`
				Error        string
				Containers   []struct{ Service, State string }
			}
		}
	}
	pool.call("GET", "/me/machines", memberToken, nil, &machines)
	var credential struct {
		AgentCommand string `json:"agent_command"`
	}
	pool.call("POST", "/me/machines/"+machines.Machines[0].ID+"/credential", memberToken, nil, &credential)

	// The member runs the one command they are shown. Two things in it are
	// about this machine and not about the pool: where Docker's socket is,
	// and whether there are NVIDIA GPUs to hand the agent.
	h.step("the member runs the install command")
	command := strings.Replace(credential.AgentCommand, "--name openpool-agent-local", "--name openpool-e2e-agent", 1)
	if socket, ok := strings.CutPrefix(os.Getenv("DOCKER_HOST"), "unix://"); ok {
		command = strings.Replace(command, "-v /var/run/docker.sock:", "-v "+socket+":", 1)
	}
	if !strings.Contains(h.dockerOutput("info", "--format", "{{json .Runtimes}}"), "nvidia") {
		command = strings.Replace(command, " --gpus all", "", 1)
	}
	require.Contains(t, command, "openpool-agent:e2e --pool "+poolURL)
	_ = exec.Command("docker", "rm", "-f", "openpool-e2e-agent").Run()
	h.run(h.dir, "sh", "-c", command+" --interval 2s")
	project := h.agentProject()
	t.Cleanup(func() {
		h.saveOutput("agent", "docker", "logs", "openpool-e2e-agent")
		_ = exec.Command("docker", "rm", "-f", "openpool-e2e-agent").Run()
		_ = exec.Command("docker", "compose", "-p", project, "down", "--remove-orphans", "--volumes").Run()
	})

	// The agent starts the app and its tunnel; the tunnel registers with the
	// edge, which asks the pool; the pool tests the runner through the edge
	// and lets it serve, and only then does the edge tell the node of it.
	h.eventually("the agent to report the app and its tunnel running", 3*time.Minute, func() bool {
		pool.call("GET", "/me/machines", memberToken, nil, &machines)
		report := machines.Machines[0].Reported
		if report == nil || len(report.Containers) != 2 {
			return false
		}
		require.Empty(t, report.Error, "the agent could not apply what the pool told it")
		return report.Containers[0].State == "running" && report.Containers[1].State == "running"
	})
	require.Equal(t, "e2e", machines.Machines[0].Reported.AgentVersion)
	var runners struct {
		Runners []struct {
			RunnerID   string `json:"runner_id"`
			State      string
			LastTestOK bool `json:"last_test_ok"`
		}
	}
	h.eventually("the pool to test the runner and let it serve", 3*time.Minute, func() bool {
		if pool.try("GET", "/me/runners", memberToken, nil, &runners) != 200 || len(runners.Runners) != 1 {
			return false
		}
		return runners.Runners[0].State == "active" && runners.Runners[0].LastTestOK
	})

	// A customer's gateway finds the app the way gateways do: it asks its
	// signer, which reads the node's /discovery.
	h.step("a customer finds the app through its signer")
	var appURL, declared string
	h.eventually("the signer to list the member's runner", time.Minute, func() bool {
		res, err := http.Get(signerURL + "/discover-orchestrators?app=" + appName)
		if err != nil {
			return false
		}
		defer res.Body.Close()
		var found []struct {
			Address string
			Runners []struct{ URL, App, Metadata string }
		}
		if res.StatusCode != http.StatusOK || json.NewDecoder(res.Body).Decode(&found) != nil {
			return false
		}
		for _, orchestrator := range found {
			for _, runner := range orchestrator.Runners {
				if runner.App == appName {
					appURL, declared = runner.URL, runner.Metadata
				}
			}
		}
		return appURL != ""
	})
	require.Equal(t, nodePublicURL+"/apps/"+runners.Runners[0].RunnerID+"/app", appURL, "the node advertises the member's runner under the id the pool knows it by, at its public address")
	// What the gateway reads about the runner is what the operator wrote for
	// the app, with the image the machine runs and the release's revision:
	// through the compose file, the tunnel, the edge, the node and the signer.
	require.Regexp(t, `^\{"deployment_revision":"sha256:[0-9a-f]{64}","note":"costs \$5","runtime":\{"image":"`+regexp.QuoteMeta(echoImage)+`","name":"proxy"\}\}$`, declared)

	// The node redeems a winning ticket some forty blocks after it was made,
	// and a devnet round is only a little longer than that. Two things
	// follow. The redemption is in the round after the call, so the customer
	// calls in the first round of a two-round window, and both fall in it.
	// And TicketBroker redeems nothing between a round beginning and its
	// being started: the node holds a ticket while it sees that, but a
	// redemption already sent when the round turns is refused, and the node
	// takes a refused redemption as final. So the customer calls halfway
	// into the round, and the redemption lands well inside the next one.
	h.step("a customer pays for a request")
	type window struct {
		ID                    string
		Status                string
		FirstRound, LastRound int64
		PotWei                string
	}
	windows := func() []window {
		var listed struct {
			Batches []struct {
				ID         string
				Status     string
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
	h.eventually("halfway into the first round of a payout window", 6*time.Minute, func() bool {
		now := chain.round()
		into := now.block - now.started
		if into < now.length/2 || into > now.length*2/3 {
			return false
		}
		for _, w := range windows() {
			if w.Status == "open" && w.FirstRound == now.initialized {
				require.Equal(t, w.FirstRound+1, w.LastRound, "a window is two rounds")
				return true
			}
		}
		return false
	})
	customer := &http.Client{Timeout: time.Minute, Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}}}
	request := func(headers map[string]string) (int, []byte) {
		t.Helper()
		req, err := http.NewRequest("POST", appURL+"/hello?from=a-customer", strings.NewReader(`{"prompt":"hi"}`))
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/json")
		for name, value := range headers {
			req.Header.Set(name, value)
		}
		res, err := customer.Do(req)
		require.NoError(t, err)
		defer res.Body.Close()
		body, err := io.ReadAll(res.Body)
		require.NoError(t, err)
		return res.StatusCode, body
	}
	// The node says what the request costs and how to pay; the signer makes
	// the payment from its deposit; the request is repeated with it.
	status, body := request(map[string]string{"Livepeer-Payer-Address": signer.address.Hex()})
	require.Equal(t, http.StatusPaymentRequired, status, string(body))
	var challenge struct {
		PaymentParams string `json:"payment_params"`
		ManifestID    string `json:"manifest_id"`
	}
	require.NoError(t, json.Unmarshal(body, &challenge))
	paymentRequest, err := json.Marshal(map[string]any{"orchestrator": challenge.PaymentParams, "ManifestID": challenge.ManifestID, "app": appName, "type": "fixed"})
	require.NoError(t, err)
	paymentRes, err := http.Post(signerURL+"/generate-live-payment", "application/json", bytes.NewReader(paymentRequest))
	require.NoError(t, err)
	paymentBody, _ := io.ReadAll(paymentRes.Body)
	paymentRes.Body.Close()
	require.Equal(t, http.StatusOK, paymentRes.StatusCode, string(paymentBody))
	var payment struct{ Payment, SegCreds string }
	require.NoError(t, json.Unmarshal(paymentBody, &payment))
	status, body = request(map[string]string{"Livepeer-Payment": payment.Payment, "Livepeer-Segment": payment.SegCreds})
	require.Equal(t, http.StatusOK, status, string(body))
	// The member's app answered: it says what it was asked, and by which path.
	var answer struct {
		Path  string
		Query map[string]string
		JSON  map[string]string `json:"json"`
	}
	require.NoError(t, json.Unmarshal(body, &answer), string(body))
	require.Equal(t, "/hello", answer.Path)
	require.Equal(t, "a-customer", answer.Query["from"])
	require.Equal(t, "hi", answer.JSON["prompt"])

	// A gateway built on Livepeer's SDK does the same with nothing of Open
	// Pool's in it: told its signer and the app, it finds the runner, pays
	// and is answered. This is what a customer's gateway is.
	h.step("a gateway built on Livepeer's SDK pays for a request")
	var viaSDK struct {
		Orchestrator string
		Runner       struct{ URL, App string }
		Answer       struct {
			Path string
			JSON map[string]string `json:"json"`
		}
	}
	sdkOut := h.runWith(trustRun, root, "uv", append(gateway, filepath.Join(root, "test", "e2e", "gateway_client.py"), signerURL, appName)...)
	require.NoError(t, json.Unmarshal([]byte(sdkOut), &viaSDK), sdkOut)
	require.Equal(t, nodePublicURL, viaSDK.Orchestrator)
	require.Equal(t, appURL, viaSDK.Runner.URL)
	require.Equal(t, "hi from the gateway SDK", viaSDK.Answer.JSON["prompt"], sdkOut)

	// What the edge published about the session reached the pool through
	// Kafka and became the member's earnings.
	h.step("the pool books the member's fees")
	var earnings struct {
		Earnings []struct {
			Round    int64
			App      string
			FeeWei   string `json:"fee_wei"`
			Sessions int
		}
	}
	h.eventually("the member's earnings", time.Minute, func() bool {
		pool.call("GET", "/me/earnings", memberToken, nil, &earnings)
		// Two requests of one cent, at a thousand dollars an ETH.
		return len(earnings.Earnings) == 1 && earnings.Earnings[0].FeeWei == "20000000000000"
	})
	require.Equal(t, appName, earnings.Earnings[0].App)
	require.Equal(t, 2, earnings.Earnings[0].Sessions)

	feeRound := earnings.Earnings[0].Round
	batch := func() window {
		for _, w := range windows() {
			if w.FirstRound <= feeRound && feeRound <= w.LastRound {
				return w
			}
		}
		t.Fatalf("no payout window holds round %d", feeRound)
		return window{}
	}
	require.Equal(t, feeRound, batch().FirstRound, "the fees are booked in the round the customers called in, the window's first")

	// The node redeems each request's ticket on the chain, from its own
	// wallet, for the orchestrator. The node says nothing of it: the pool
	// service reads it from the chain.
	h.step("the node redeems the tickets and the pool service reads them from the chain")
	ticketPaid := crypto.Keccak256Hash([]byte("WinningTicketTransfer(address,address,uint256)"))
	var redemptions []types.Log
	h.eventually("both redemptions on the chain", 4*time.Minute, func() bool {
		redemptions, err = chain.eth.FilterLogs(ctx, ethereum.FilterQuery{FromBlock: big.NewInt(0), Addresses: []ethcommon.Address{chain.broker},
			Topics: [][]ethcommon.Hash{{ticketPaid}, nil, {ethcommon.BytesToHash(orch.address.Bytes())}}})
		require.NoError(t, err)
		return len(redemptions) >= 2
	})
	require.Len(t, redemptions, 2)
	for _, redemption := range redemptions {
		require.Equal(t, ticketValue, new(big.Int).SetBytes(redemption.Data).String())
		require.Equal(t, signer.address, ethcommon.BytesToAddress(redemption.Topics[1].Bytes()), "the customer's signer paid it")
		redeemTx, _, err := chain.eth.TransactionByHash(ctx, redemption.TxHash)
		require.NoError(t, err)
		redeemer, err := types.Sender(types.LatestSignerForChainID(chain.id), redeemTx)
		require.NoError(t, err)
		require.Equal(t, nodeWallet.address, redeemer, "the node redeems from its own wallet, not the orchestrator's")
		h.logf("redeemed: transaction %s moved %s wei to the orchestrator", redemption.TxHash.Hex(), ticketValue)
	}

	// The window's rounds end, it is closed with what the node redeemed in
	// it as its pot, the operator approves, and the pool pays the member
	// from its wallet.
	h.step("the window closes and the operator approves the payout")
	h.eventually("the payout window to close", 5*time.Minute, func() bool { return batch().Status != "open" })
	require.Equal(t, "ready", batch().Status, "a window with a pot and a member who earned waits for approval")
	require.Equal(t, "20000000000000000", batch().PotWei, "the pot is the two tickets the node redeemed, each counted once")
	batchID := batch().ID
	pool.call("POST", "/admin/batches/"+batchID+"/approve", admin, nil, nil)
	var detail struct {
		Status string
		Items  []struct {
			Address   string
			AmountWei string `json:"amount_wei"`
			Status    string
			TxHash    string `json:"tx_hash"`
			Error     string
		}
	}
	h.eventually("the payment to be confirmed on the chain", 3*time.Minute, func() bool {
		pool.call("GET", "/admin/batches/"+batchID, admin, nil, &detail)
		if len(detail.Items) == 1 && detail.Items[0].Error != "" {
			t.Fatalf("the payment failed: %s", detail.Items[0].Error)
		}
		return detail.Status == "sent"
	})
	require.Len(t, detail.Items, 1)
	require.Equal(t, strings.ToLower(memberAddress.Hex()), strings.ToLower(detail.Items[0].Address))
	require.Equal(t, "confirmed", detail.Items[0].Status)
	// The pot was two tickets of 0.01 ETH. The pool keeps 15%; the member,
	// the only one who earned, gets the rest.
	require.Equal(t, "17000000000000000", detail.Items[0].AmountWei)
	require.Equal(t, "17000000000000000", chain.balance(memberAddress).String(), "what the member's address holds is what the pool paid it")
	h.logf("paid: transaction %s sent %s wei to %s", detail.Items[0].TxHash, detail.Items[0].AmountWei, memberAddress.Hex())

	var payouts struct {
		Payouts []struct {
			Status    string
			AmountWei string `json:"amount_wei"`
			TxHash    string `json:"tx_hash"`
		}
	}
	pool.call("GET", "/me/payouts", memberToken, nil, &payouts)
	require.Len(t, payouts.Payouts, 1)
	require.Equal(t, "confirmed", payouts.Payouts[0].Status)
	require.Equal(t, detail.Items[0].TxHash, payouts.Payouts[0].TxHash)

	// The operator unassigns the app; the machine stops running it without
	// the member doing anything, and the node stops advertising it.
	h.step("the operator unassigns the app and the machine stops running it")
	pool.call("PUT", "/admin/machines/"+machines.Machines[0].ID+"/assignments", admin, map[string]any{"assignments": []any{}}, nil)
	h.eventually("the agent to take the app down", 2*time.Minute, func() bool {
		return h.dockerOutput("ps", "--all", "--quiet", "--filter", "label=com.docker.compose.project="+project) == ""
	})
	h.eventually("the node to stop advertising the runner", time.Minute, func() bool {
		res, err := customer.Get(nodePublicURL + "/discovery")
		if err != nil {
			return false
		}
		defer res.Body.Close()
		listed, _ := io.ReadAll(res.Body)
		return res.StatusCode == http.StatusOK && !strings.Contains(string(listed), runners.Runners[0].RunnerID)
	})
}
