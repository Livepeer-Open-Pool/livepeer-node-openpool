package edge

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/accounts"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/stretchr/testify/require"

	"github.com/Livepeer-Open-Pool/pool/internal/tunnelclient"
)

// The pool service and the orchestrator beside it share no code. They agree
// on an admission webhook, a few administrative endpoints, a probe and the
// events. This test runs the real pool service as a process, beside an
// unmodified livepeer/node and the edge, and takes one member from applying
// to serving work to being owed a payout. A drift in that agreement, on any
// side, fails here.
//
// It began as the go-livepeer fork's TestOpenPoolServiceAndOrchestratorAgree,
// where the orchestrator was the fork's. What it shows is the same.
//
// The node runs with no chain, so two things are stood in for: the round,
// which the test sets, and the price the node would advertise in wei, which
// the test gives the edge. A redeemed ticket is uploaded as the fork's
// orchestrator would have written it. Real payments are the devnet run's.

const contractPoolSecret = "the-pool-secret-shared-by-both"

type syncBuffer struct {
	mu  sync.Mutex
	buf strings.Builder
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// poolService is the pool service running as a process.
type poolService struct {
	t   *testing.T
	url string
	log *syncBuffer
}

func buildPoolService(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs("../..")
	require.NoError(t, err)
	bin := filepath.Join(t.TempDir(), "openpool")
	build := exec.Command("go", "build", "-o", bin, "./cmd/openpool")
	build.Dir = root
	out, err := build.CombinedOutput()
	require.NoError(t, err, string(out))
	return bin
}

// startPoolService runs the pool service pointed at the edge: tunnels
// register at edgePublic, and it drives and tests runners at edgeAdmin.
func startPoolService(t *testing.T, bin, listen, edgePublic, edgeAdmin string) *poolService {
	t.Helper()
	p := &poolService{t: t, url: "http://" + listen, log: &syncBuffer{}}
	cmd := exec.Command(bin)
	cmd.Env = append(os.Environ(),
		"OPENPOOL_REGION_ID=test-region",
		"OPENPOOL_REGION_NAME=Test Region",
		"OPENPOOL_LISTEN="+listen,
		"OPENPOOL_PUBLIC_URL="+p.url,
		"OPENPOOL_DB_PATH="+filepath.Join(t.TempDir(), "pool.db"),
		"OPENPOOL_COMPOSE_KEY_FILE="+filepath.Join(t.TempDir(), "compose.key"),
		"OPENPOOL_ORCHESTRATOR_URL="+edgePublic,
		"OPENPOOL_ORCHESTRATOR_CLI_URL="+edgeAdmin,
		"OPENPOOL_ORCHESTRATOR_PROBE_URL="+edgeAdmin,
		"OPENPOOL_POOL_SECRET="+contractPoolSecret,
		"OPENPOOL_SESSION_SECRET=a-session-signing-secret-of-enough-length",
		"OPENPOOL_ADMIN_EMAIL=ops@open-pool.com",
		"OPENPOOL_SIGN_IN_DOMAINS=app.open-pool.com",
		"OPENPOOL_RECONCILE_INTERVAL=200ms",
		"OPENPOOL_PAYOUT_INTERVAL=200ms",
		"OPENPOOL_SETTLE_DELAY=300ms",
	)
	cmd.Stderr = p.log
	require.NoError(t, cmd.Start())
	t.Cleanup(func() {
		_ = cmd.Process.Signal(os.Interrupt)
		done := make(chan struct{})
		go func() { _ = cmd.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			_ = cmd.Process.Kill()
		}
		if t.Failed() {
			t.Logf("the pool service's log:\n%s", p.log.String())
		}
	})
	require.Eventually(t, func() bool {
		res, err := http.Get(p.url + "/healthz")
		if err != nil {
			return false
		}
		res.Body.Close()
		return res.StatusCode == http.StatusOK
	}, 20*time.Second, 50*time.Millisecond, "the pool service did not start: %s", p.log.String())
	return p
}

func (p *poolService) call(status int, method, path, token string, body, out any) {
	p.t.Helper()
	var reader io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		require.NoError(p.t, err)
		reader = bytes.NewReader(data)
	}
	req, err := http.NewRequest(method, p.url+path, reader)
	require.NoError(p.t, err)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	res, err := http.DefaultClient.Do(req)
	require.NoError(p.t, err)
	defer res.Body.Close()
	data, _ := io.ReadAll(res.Body)
	require.Equal(p.t, status, res.StatusCode, "%s %s: %s", method, path, data)
	if out != nil {
		require.NoError(p.t, json.Unmarshal(data, out), string(data))
	}
}

var signInCode = regexp.MustCompile(`code=(\d{6})`)

// signInAdmin signs the operator in. Email is not configured, so the pool
// service writes the sign-in code to its log.
func (p *poolService) signInAdmin() string {
	p.t.Helper()
	p.call(http.StatusNoContent, "POST", "/v1/auth/admin/code", "", map[string]string{"email": "ops@open-pool.com"}, nil)
	var code string
	require.Eventually(p.t, func() bool {
		match := signInCode.FindStringSubmatch(p.log.String())
		if match == nil {
			return false
		}
		code = match[1]
		return true
	}, 5*time.Second, 20*time.Millisecond)
	var session struct {
		Token string `json:"token"`
	}
	p.call(http.StatusOK, "POST", "/v1/auth/admin/verify", "", map[string]string{"email": "ops@open-pool.com", "code": code}, &session)
	return session.Token
}

// uploadEvents stands in for Kafka: it hands each event to the pool
// service's upload endpoint, byte for byte as it would have been written to
// the topic.
type uploadEvents struct{ url string }

func (u uploadEvents) Publish(ctx context.Context, _ string, value []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.url+"/v1/orchestrator/events", bytes.NewReader(append(value, '\n')))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+contractPoolSecret)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("pool service answered %d", res.StatusCode)
	}
	return nil
}

func TestThePoolServiceTheEdgeAndAnUnmodifiedNodeAgree(t *testing.T) {
	node := startRealNode(t) // skips without OPENPOOL_TEST_NODE_BIN
	bin := buildPoolService(t)
	poolAddr := freeAddr(t)
	poolURL := "http://" + poolAddr

	// The edge, as openpool-edge runs it: the pool service's webhook admits,
	// events go to the pool service, and the round is the node's.
	var round atomic.Int64
	round.Store(4100)
	currentRound := func(context.Context) (int64, error) { return round.Load(), nil }
	admitter, err := NewWebhookAdmitter(poolURL+"/v1/orchestrator/admit", contractPoolSecret, 5*time.Second)
	require.NoError(t, err)
	emitter := NewEmitter(uploadEvents{url: poolURL}, "0x00000000000000000000000000000000000000AA", currentRound, quiet())
	registry, err := NewRegistry(Options{
		Admitter: admitter, Events: emitter, PoolSecret: contractPoolSecret, OrchAddress: "0x00000000000000000000000000000000000000AA",
		HeartbeatInterval: 200 * time.Millisecond, HeartbeatTTL: 5 * time.Second, Logger: quiet(),
	})
	require.NoError(t, err)
	public := newServer(t, registry.PublicHandler())
	runners := newServer(t, registry.RunnerHandler())
	admin := newServer(t, registry.AdminHandler(currentRound))
	registrar, err := NewRegistrar(registry, NodeOptions{URL: node.url, BootstrapSecret: realNodeBootstrapSecret, RunnerBaseURL: runners.URL, Logger: quiet()})
	require.NoError(t, err)
	ctx, stop := context.WithCancel(context.Background())
	var running sync.WaitGroup
	running.Add(3)
	go func() { defer running.Done(); registry.Run(ctx.Done()) }()
	go func() { defer running.Done(); emitter.Run(ctx) }()
	go func() { defer running.Done(); registrar.Run(ctx) }()
	t.Cleanup(func() {
		stop()
		running.Wait()
		registry.Close()
	})

	pool := startPoolService(t, bin, poolAddr, public.URL, admin.URL)
	operator := pool.signInAdmin()

	// The operator defines the pool: a GPU, two apps, the terms.
	var gpu struct {
		ID string `json:"id"`
	}
	pool.call(http.StatusCreated, "POST", "/v1/admin/gpus", operator, map[string]any{"name": "NVIDIA RTX 4090", "vram_mb": 24564}, &gpu)
	appDefinition := func(name string) map[string]any {
		return map[string]any{
			"name": name, "mode": "single-shot", "price": map[string]string{"price": "0.50", "unit": "hour"}, "required_version": "1.0.0",
			"container": map[string]any{
				"image": "vllm/vllm-openai@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef", "port": 8000,
			},
			"default_capacity": 2, "max_capacity": 4,
		}
	}
	var vllm struct {
		ID string `json:"id"`
	}
	// The app's test: its model list must answer and name the model.
	vllmDefinition := appDefinition("vllm/qwen2.5-7b-instruct")
	vllmDefinition["test"] = map[string]any{"method": "GET", "path": "/v1/models", "expect_status": 200, "expect_contains": []string{"qwen"}, "timeout_ms": 5000}
	pool.call(http.StatusCreated, "POST", "/v1/admin/apps", operator, vllmDefinition, &vllm)
	pool.call(http.StatusCreated, "POST", "/v1/admin/apps", operator, appDefinition("flux/schnell"), nil)
	pool.call(http.StatusOK, "POST", "/v1/admin/terms", operator, map[string]string{"scope": "global", "body": "Be good."}, nil)

	// The catalog's prices are now the edge's price table.
	prices := func() map[string]Price {
		registry.mu.Lock()
		defer registry.mu.Unlock()
		out := map[string]Price{}
		for app, price := range registry.prices {
			out[app] = price
		}
		return out
	}
	require.Eventually(t, func() bool { return len(prices()) == 2 }, 5*time.Second, 20*time.Millisecond)
	require.Equal(t, Price{Price: "0.50", Currency: "usd", Unit: "hour"}, prices()["vllm/qwen2.5-7b-instruct"])

	// A member signs in with a wallet, applies, and is approved with one app assigned.
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	address := crypto.PubkeyToAddress(key.PublicKey).Hex()
	sign := func(message string) string {
		sig, err := crypto.Sign(accounts.TextHash([]byte(message)), key)
		require.NoError(t, err)
		sig[crypto.RecoveryIDOffset] += 27
		return hexutil.Encode(sig)
	}
	var challenge struct {
		Nonce string `json:"nonce"`
	}
	pool.call(http.StatusOK, "POST", "/v1/auth/wallet/nonce", "", nil, &challenge)
	signIn := fmt.Sprintf("app.open-pool.com wants you to sign in with your Ethereum account:\n%s\n\nSign in to Open Pool.\n\n"+
		"URI: https://app.open-pool.com\nVersion: 1\nChain ID: 42161\nNonce: %s\nIssued At: %s",
		address, challenge.Nonce, time.Now().UTC().Format(time.RFC3339))
	var session struct {
		Token string `json:"token"`
	}
	pool.call(http.StatusOK, "POST", "/v1/auth/wallet/verify", "", map[string]string{"message": signIn, "signature": sign(signIn)}, &session)
	member := session.Token

	draft := map[string]any{
		"display_name": "Alice",
		"machines":     []map[string]any{{"label": "box-1", "gpus": []map[string]any{{"gpu_id": gpu.ID, "count": 2}}}},
	}
	var toSign struct {
		Message string `json:"message"`
	}
	pool.call(http.StatusOK, "POST", "/v1/applications/message", member, draft, &toSign)
	draft["signature"] = sign(toSign.Message)
	var application struct {
		ID string `json:"id"`
	}
	pool.call(http.StatusCreated, "POST", "/v1/applications", member, draft, &application)
	var approved struct {
		ID string `json:"id"`
	}
	pool.call(http.StatusOK, "POST", "/v1/admin/applications/"+application.ID+"/approve", operator, map[string]any{
		"machines": []map[string]any{{"machine": 0, "assignments": []map[string]any{{"app_id": vllm.ID}}}},
	}, &approved)

	var machines struct {
		Machines []struct {
			ID string `json:"id"`
		} `json:"machines"`
	}
	pool.call(http.StatusOK, "GET", "/v1/me/machines", member, nil, &machines)
	require.Len(t, machines.Machines, 1)
	var credential struct {
		Secret string `json:"secret"`
	}
	pool.call(http.StatusCreated, "POST", "/v1/me/machines/"+machines.Machines[0].ID+"/credential", member, nil, &credential)

	// The member's machine starts the tunnel command with its credential. The
	// app behind it answers well until it is broken.
	var broken, sawProbeSecret atomic.Bool
	startTunnel := func(app string, log io.Writer) *tunnelclient.Client {
		target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Livepeer-Probe-Secret") != "" {
				sawProbeSecret.Store(true)
			}
			if broken.Load() {
				http.Error(w, "CUDA out of memory", http.StatusInternalServerError)
				return
			}
			_, _ = io.WriteString(w, `{"data":[{"id":"qwen2.5-7b-instruct"}]}`)
		}))
		t.Cleanup(target.Close)
		client, err := tunnelclient.New(tunnelclient.Config{
			Orchestrator: public.URL, Credential: credential.Secret, Target: target.URL,
			App: app, Mode: "single-shot", Version: "1.0.0", Capacity: 2,
			Logger: slog.New(slog.NewTextHandler(log, nil)),
		})
		require.NoError(t, err)
		runCtx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() { _ = client.Run(runCtx); close(done) }()
		t.Cleanup(func() {
			cancel()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
			}
		})
		return client
	}
	client := startTunnel("vllm/qwen2.5-7b-instruct", io.Discard)
	require.Eventually(t, func() bool {
		listed := registry.Runners()
		return len(listed) == 1 && listed[0].TunnelConnected
	}, 10*time.Second, 20*time.Millisecond)
	runnerID := client.RunnerID()

	// The edge admitted it under the member the pool service named.
	listed := registry.Runners()
	require.Equal(t, approved.ID, listed[0].MemberID)
	require.Equal(t, address, listed[0].PayoutAddress)
	state := func() string {
		current := registry.Runners()
		if len(current) != 1 {
			return ""
		}
		return current[0].State
	}

	// Nobody promotes it by hand: the pool service tests it with a probe, it
	// passes, and it goes from probation to active. The node then advertises it.
	require.Eventually(t, func() bool { return state() == StateActive }, 15*time.Second, 50*time.Millisecond)
	require.False(t, sawProbeSecret.Load(), "the runner never sees the pool secret")
	var runnerURL string
	require.Eventually(t, func() bool {
		var ok bool
		runnerURL, ok = node.discovered(runnerID)
		return ok
	}, 10*time.Second, 20*time.Millisecond)

	// The pool service sees the same runner, traced to its machine.
	var poolRunners struct {
		Runners []struct {
			RunnerID   string `json:"runner_id"`
			MachineID  string `json:"machine_id"`
			LastTestOK bool   `json:"last_test_ok"`
		} `json:"runners"`
	}
	pool.call(http.StatusOK, "GET", "/v1/admin/runners", operator, nil, &poolRunners)
	require.Len(t, poolRunners.Runners, 1)
	require.Equal(t, runnerID, poolRunners.Runners[0].RunnerID)
	require.Equal(t, machines.Machines[0].ID, poolRunners.Runners[0].MachineID)
	require.True(t, poolRunners.Runners[0].LastTestOK)

	// A customer's request, through the node, is answered by the member's
	// app. With a chain the node would advertise the runner's price in wei;
	// the test gives the edge that price. The session becomes the member's
	// earnings, and a ticket the node redeemed becomes the window's pot.
	registry.setWeiPrices(map[string]weiPrice{runnerID: {wei: big.NewInt(1_000_000_000), unit: "seconds"}})
	res, err := http.Get(runnerURL + "/v1/models")
	require.NoError(t, err)
	body, _ := io.ReadAll(res.Body)
	res.Body.Close()
	require.Equal(t, http.StatusOK, res.StatusCode, string(body))
	require.Contains(t, string(body), "qwen2.5-7b-instruct")
	const payer = "0x00000000000000000000000000000000000000c1"
	require.NoError(t, uploadEvents{url: poolURL}.Publish(context.Background(), "", []byte(`{"event_id":"redeemed-1","event_type":"orchestrator_ticket_redeemed",`+
		`"orch_address":"0x00000000000000000000000000000000000000AA","ts_ms":1790000000000,"sender":"`+payer+`","face_value_wei":"2000000000000000000",`+
		`"tx_hash":"0x01","round":4101,"creation_round":4100}`)))
	var earnings struct {
		Earnings []struct {
			Round    int64  `json:"round"`
			App      string `json:"app"`
			FeeWei   string `json:"fee_wei"`
			Sessions int64  `json:"sessions"`
		} `json:"earnings"`
	}
	require.Eventually(t, func() bool {
		pool.call(http.StatusOK, "GET", "/v1/me/earnings", member, nil, &earnings)
		return len(earnings.Earnings) == 1 && earnings.Earnings[0].FeeWei != "0" && earnings.Earnings[0].Sessions == 1
	}, 15*time.Second, 100*time.Millisecond)
	require.Equal(t, int64(4100), earnings.Earnings[0].Round, "booked in the round the edge stamped")
	require.Equal(t, "vllm/qwen2.5-7b-instruct", earnings.Earnings[0].App)
	fee, ok := new(big.Int).SetString(earnings.Earnings[0].FeeWei, 10)
	require.True(t, ok)
	require.Positive(t, fee.Sign(), "the session was worth its length at the runner's price")
	require.Equal(t, int64(1), earnings.Earnings[0].Sessions, "the pool's own tests are not counted as work")

	// The window's seven rounds pass. The pool service closes it and works
	// out the payment: the 2 ETH redeemed, less the 15% commission, all to
	// the one member who earned fees.
	round.Store(4107)
	var batch struct {
		Status     string `json:"status"`
		PayableWei string `json:"payable_wei"`
		Items      []struct {
			Address   string `json:"address"`
			AmountWei string `json:"amount_wei"`
		} `json:"items"`
	}
	require.Eventually(t, func() bool {
		var batches struct {
			Batches []struct {
				ID     string `json:"id"`
				Status string `json:"status"`
			} `json:"batches"`
		}
		pool.call(http.StatusOK, "GET", "/v1/admin/batches", operator, nil, &batches)
		for _, b := range batches.Batches {
			if b.ID == "batch_4100" && b.Status == "ready" {
				return true
			}
		}
		return false
	}, 15*time.Second, 100*time.Millisecond)
	pool.call(http.StatusOK, "GET", "/v1/admin/batches/batch_4100", operator, nil, &batch)
	require.Equal(t, "1700000000000000000", batch.PayableWei)
	require.Len(t, batch.Items, 1)
	require.Equal(t, address, batch.Items[0].Address)
	require.Equal(t, "1700000000000000000", batch.Items[0].AmountWei)
	pool.call(http.StatusOK, "POST", "/v1/admin/batches/batch_4100/approve", operator, nil, &batch)
	require.Equal(t, "approved", batch.Status)

	// The app breaks. Three failed tests in a row suspend the runner, the
	// node stops advertising it, and the member can read why.
	broken.Store(true)
	var result struct {
		OK     bool   `json:"ok"`
		Detail string `json:"detail"`
	}
	for range 3 {
		pool.call(http.StatusOK, "POST", "/v1/admin/runners/"+runnerID+"/test", operator, nil, &result)
		require.False(t, result.OK)
	}
	require.Equal(t, "answered 500, expected 200: CUDA out of memory", result.Detail)
	require.Equal(t, StateSuspended, state())
	require.Eventually(t, func() bool { _, advertised := node.discovered(runnerID); return !advertised }, 10*time.Second, 20*time.Millisecond)
	var tests struct {
		Tests []struct {
			OK bool `json:"ok"`
		} `json:"tests"`
	}
	pool.call(http.StatusOK, "GET", "/v1/me/tests", member, nil, &tests)
	require.Len(t, tests.Tests, 4)

	// It is fixed. Three passes bring it back without anyone stepping in.
	broken.Store(false)
	for range 3 {
		pool.call(http.StatusOK, "POST", "/v1/admin/runners/"+runnerID+"/test", operator, nil, &result)
		require.True(t, result.OK)
	}
	require.Equal(t, StateActive, state())
	require.Eventually(t, func() bool { _, advertised := node.discovered(runnerID); return advertised }, 10*time.Second, 20*time.Millisecond)

	// The same credential cannot serve an app the machine was not assigned;
	// the tunnel command's log says why.
	refusedLog := &syncBuffer{}
	startTunnel("flux/schnell", refusedLog)
	require.Eventually(t, func() bool {
		return strings.Contains(refusedLog.String(), "403 this machine is not assigned flux/schnell")
	}, 15*time.Second, 50*time.Millisecond, refusedLog.String())
	require.Len(t, registry.Runners(), 1)

	// The operator unassigns the app: the runner is drained and, being idle,
	// removed; the machine is refused when it tries to come back.
	pool.call(http.StatusOK, "PUT", "/v1/admin/machines/"+machines.Machines[0].ID+"/assignments", operator, map[string]any{"assignments": []any{}}, nil)
	require.Eventually(t, func() bool { return len(registry.Runners()) == 0 }, 15*time.Second, 50*time.Millisecond)
	time.Sleep(3 * time.Second) // the tunnel command tries again after a second or two
	require.Empty(t, registry.Runners())
	_, advertised := node.discovered(runnerID)
	require.False(t, advertised)

	// A ban is accepted whether or not the member has runners registered.
	pool.call(http.StatusOK, "POST", "/v1/admin/members/"+approved.ID+"/ban", operator, map[string]string{"reason": "contract test"}, nil)

	require.Zero(t, emitter.Dropped(), "every event reached the pool service")
}
