package edge

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// These tests run an unmodified livepeer/node beside the edge. They need the
// path of a `livepeer` executable in OPENPOOL_TEST_NODE_BIN and are skipped
// without it; `make node-check` downloads the release named in NODE_VERSION
// and runs them.

// realNode is a livepeer orchestrator process, off-chain, taking runners from
// the test's own machine.
type realNode struct {
	t       *testing.T
	bin     string
	config  string
	url     string
	metrics string
	cmd     *exec.Cmd
	exited  chan struct{}
	log     *os.File
}

const realNodeBootstrapSecret = "bootstrap-secret-for-the-test"

func startRealNode(t *testing.T) *realNode {
	t.Helper()
	bin := os.Getenv("OPENPOOL_TEST_NODE_BIN")
	if bin == "" {
		t.Skip("OPENPOOL_TEST_NODE_BIN is not set; run `make node-check`")
	}
	dir := t.TempDir()
	secret := filepath.Join(dir, "bootstrap.secret")
	require.NoError(t, os.WriteFile(secret, []byte(realNodeBootstrapSecret), 0o600)) // exact bytes: no newline
	listen, metrics := freeAddr(t), freeAddr(t)
	config := filepath.Join(dir, "orchestrator.toml")
	require.NoError(t, os.WriteFile(config, []byte(fmt.Sprintf(`DataDir = %q
Listen = %q
MetricsListen = %q
BootstrapSecretFile = %q
HeartbeatInterval = "200ms"
HeartbeatTTL = "5s"
RunnerGrants = ["127.0.0.1"]
`, filepath.Join(dir, "data"), listen, metrics, secret)), 0o600))
	logFile, err := os.Create(filepath.Join(dir, "node.log"))
	require.NoError(t, err)
	n := &realNode{t: t, bin: bin, config: config, url: "http://" + listen, metrics: "http://" + metrics, log: logFile}
	n.start()
	t.Cleanup(func() {
		n.stop()
		if t.Failed() {
			if data, err := os.ReadFile(logFile.Name()); err == nil {
				t.Logf("livepeer/node's log:\n%s", data)
			}
		}
	})
	return n
}

func (n *realNode) start() {
	n.t.Helper()
	n.cmd = exec.Command(n.bin, "orchestrator", "--config", n.config)
	n.cmd.Stdout, n.cmd.Stderr = n.log, n.log
	// Its own home, so that nothing is read from or written to the developer's.
	n.cmd.Env = append(os.Environ(), "HOME="+filepath.Dir(n.config))
	require.NoError(n.t, n.cmd.Start())
	n.exited = make(chan struct{})
	go func(cmd *exec.Cmd, exited chan struct{}) {
		_ = cmd.Wait()
		close(exited)
	}(n.cmd, n.exited)
	require.Eventually(n.t, func() bool {
		res, err := http.Get(n.metrics + "/readyz")
		if err != nil {
			return false
		}
		res.Body.Close()
		return res.StatusCode == http.StatusOK
	}, 20*time.Second, 50*time.Millisecond, "livepeer/node becomes ready")
}

func (n *realNode) stop() {
	if n.cmd == nil || n.cmd.Process == nil {
		return
	}
	_ = n.cmd.Process.Signal(syscall.SIGTERM)
	select {
	case <-n.exited:
	case <-time.After(10 * time.Second):
		_ = n.cmd.Process.Kill()
		<-n.exited
	}
	n.cmd = nil
}

// discovered returns the address the node advertises for the runner, and
// whether it advertises one.
func (n *realNode) discovered(runnerID string) (string, bool) {
	res, err := http.Get(n.url + "/discovery")
	if err != nil {
		return "", false
	}
	defer res.Body.Close()
	var entries []struct {
		Runners []struct {
			URL string `json:"url"`
			App string `json:"app"`
		} `json:"runners"`
	}
	if err := json.NewDecoder(res.Body).Decode(&entries); err != nil {
		return "", false
	}
	for _, entry := range entries {
		for _, runner := range entry.Runners {
			if strings.Contains(runner.URL, "/apps/"+runnerID+"/") {
				return runner.URL, true
			}
		}
	}
	return "", false
}

// declared returns what the node's discovery says the runner declares.
func (n *realNode) declared(t *testing.T, runnerID string) string {
	t.Helper()
	res, err := http.Get(n.url + "/discovery")
	require.NoError(t, err)
	defer res.Body.Close()
	var entries []struct {
		Runners []struct {
			URL      string `json:"url"`
			Metadata string `json:"metadata"`
		} `json:"runners"`
	}
	require.NoError(t, json.NewDecoder(res.Body).Decode(&entries))
	for _, entry := range entries {
		for _, runner := range entry.Runners {
			if strings.Contains(runner.URL, "/apps/"+runnerID+"/") {
				return runner.Metadata
			}
		}
	}
	t.Fatalf("the node's discovery does not list %s", runnerID)
	return ""
}

func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer l.Close()
	return l.Addr().String()
}

func TestAnActiveRunnerIsServedThroughAnUnmodifiedNode(t *testing.T) {
	node := startRealNode(t)
	e := newEdgeServers(t)
	registrar, err := NewRegistrar(e.registry, NodeOptions{URL: node.url, BootstrapSecret: realNodeBootstrapSecret, RunnerBaseURL: e.runners.URL, Version: "openpool-edge/test", Logger: quiet()})
	require.NoError(t, err)
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		registrar.Run(ctx)
	}()
	t.Cleanup(func() {
		stop()
		<-done
	})

	// A member's machine joins, on probation as the pool service admits it.
	app := newApp(t)
	client, _, _ := startRunner(t, e, app.URL)
	runnerID := client.RunnerID()
	require.Eventually(t, registrar.Registered, 5*time.Second, 20*time.Millisecond)

	t.Run("a runner on probation is not advertised", func(t *testing.T) {
		// Several of the node's heartbeat intervals: long enough for it to
		// have listed the runner, had it been told of it.
		require.Never(t, func() bool { _, ok := node.discovered(runnerID); return ok }, time.Second, 50*time.Millisecond)
		res, err := http.Get(node.url + "/apps/" + runnerID + "/app/hello")
		require.NoError(t, err)
		res.Body.Close()
		require.Equal(t, http.StatusNotFound, res.StatusCode, "to a customer a runner on probation does not exist")
	})

	var address string
	t.Run("made active, it is advertised and a customer's request reaches the app", func(t *testing.T) {
		require.NoError(t, e.registry.SetState(runnerID, StateActive, "passed its test"))
		require.Eventually(t, func() bool {
			var ok bool
			address, ok = node.discovered(runnerID)
			return ok
		}, 5*time.Second, 20*time.Millisecond)
		require.Equal(t, node.url+"/apps/"+runnerID+"/app", address, "the runner's public address carries the pool's own id for it")
		require.Equal(t, runnerDeclaration, node.declared(t, runnerID), "a gateway reads the runner's declaration as the machine was told to make it")

		res, err := http.Post(address+"/v1/echo?x=1", "application/json", strings.NewReader(`{"hello":"world"}`))
		require.NoError(t, err)
		defer res.Body.Close()
		body, _ := io.ReadAll(res.Body)
		require.Equal(t, http.StatusOK, res.StatusCode, string(body))
		var got struct {
			Method, Path, Query, Body string
			Headers                   http.Header
		}
		require.NoError(t, json.Unmarshal(body, &got))
		require.Equal(t, "POST", got.Method)
		require.Equal(t, "/v1/echo", got.Path)
		require.Equal(t, "x=1", got.Query)
		require.Equal(t, `{"hello":"world"}`, got.Body)
		// What the node tells a runner about the session, which the edge will
		// measure sessions by.
		require.Equal(t, runnerID, got.Headers.Get("Livepeer-Runner-Route"))
		require.NotEmpty(t, got.Headers.Get("Livepeer-Session-Id"))
	})

	t.Run("suspended, it is withdrawn", func(t *testing.T) {
		require.NoError(t, e.registry.SetState(runnerID, StateSuspended, "failed its tests"))
		require.Eventually(t, func() bool { _, ok := node.discovered(runnerID); return !ok }, 5*time.Second, 20*time.Millisecond)
		res, err := http.Get(address + "/hello")
		require.NoError(t, err)
		res.Body.Close()
		require.NotEqual(t, http.StatusOK, res.StatusCode, "a suspended runner takes no new work")

		require.NoError(t, e.registry.SetState(runnerID, StateActive, "passed again"))
		require.Eventually(t, func() bool { _, ok := node.discovered(runnerID); return ok }, 5*time.Second, 20*time.Millisecond)
	})

	t.Run("a runner whose tunnel dropped serves again once it is back", func(t *testing.T) {
		client.DropTunnel()
		// The tunnel command reconnects by itself within a second or two.
		require.Eventually(t, func() bool {
			_, ok := node.discovered(runnerID)
			return ok && e.registry.Runners()[0].Ready
		}, 10*time.Second, 20*time.Millisecond)
		res, err := http.Get(address + "/hello")
		require.NoError(t, err)
		res.Body.Close()
		require.Equal(t, http.StatusOK, res.StatusCode)
	})

	t.Run("when the node restarts, the runner comes back without its tunnel dropping", func(t *testing.T) {
		node.stop()
		node.start()

		require.Eventually(t, func() bool { _, ok := node.discovered(runnerID); return ok }, 15*time.Second, 50*time.Millisecond)
		res, err := http.Get(address + "/hello")
		require.NoError(t, err)
		res.Body.Close()
		require.Equal(t, http.StatusOK, res.StatusCode)
		require.Equal(t, runnerID, client.RunnerID(), "the member's registration with the edge is the same one")
		require.Len(t, e.admitter.calls(), 1, "the pool service was not asked again")
	})
}

func TestStoppingTheEdgeWithdrawsItsRunnersFromTheNode(t *testing.T) {
	node := startRealNode(t)
	e := newEdgeServers(t)
	e.admitter.answer = func(AdmissionRequest) (*AdmissionResponse, error) {
		return &AdmissionResponse{Allow: true, MemberID: "m1", State: StateActive}, nil
	}
	registrar, err := NewRegistrar(e.registry, NodeOptions{URL: node.url, BootstrapSecret: realNodeBootstrapSecret, RunnerBaseURL: e.runners.URL, Logger: quiet()})
	require.NoError(t, err)
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		registrar.Run(ctx)
	}()
	app := newApp(t)
	client, _, _ := startRunner(t, e, app.URL)
	runnerID := client.RunnerID()
	require.Eventually(t, func() bool { _, ok := node.discovered(runnerID); return ok }, 5*time.Second, 20*time.Millisecond)

	stop()
	<-done

	_, ok := node.discovered(runnerID)
	require.False(t, ok, "the node is told at once, and does not have to wait for the heartbeats to stop")
}

func TestASessionTheRealNodeOpensIsReportedByTheIdTheNodeGaveIt(t *testing.T) {
	node := startRealNode(t)
	sink := &published{}
	emitter := NewEmitter(sink, "", nil, quiet())
	admitter := &stubAdmitter{answer: func(AdmissionRequest) (*AdmissionResponse, error) {
		return &AdmissionResponse{Allow: true, MemberID: "m1", State: StateActive}, nil
	}}
	r, err := NewRegistry(Options{Admitter: admitter, Events: emitter, Logger: quiet(), HeartbeatInterval: 50 * time.Millisecond, HeartbeatTTL: 5 * time.Second})
	require.NoError(t, err)
	require.NoError(t, r.SetPrices(map[string]Price{"echo": {Price: "0.50"}}))
	e := &edgeServers{registry: r, admitter: admitter, public: newServer(t, r.PublicHandler()), runners: newServer(t, r.RunnerHandler())}
	registrar, err := NewRegistrar(r, NodeOptions{URL: node.url, BootstrapSecret: realNodeBootstrapSecret, RunnerBaseURL: e.runners.URL, Logger: quiet()})
	require.NoError(t, err)
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		go emitter.Run(ctx)
		registrar.Run(ctx)
	}()
	t.Cleanup(func() {
		stop()
		<-done
		r.Close()
	})
	app := newApp(t)
	client, _, _ := startRunner(t, e, app.URL)
	runnerID := client.RunnerID()
	var address string
	require.Eventually(t, func() bool {
		var ok bool
		address, ok = node.discovered(runnerID)
		return ok
	}, 5*time.Second, 20*time.Millisecond)

	res, err := http.Get(address + "/hello")
	require.NoError(t, err)
	body, _ := io.ReadAll(res.Body)
	res.Body.Close()
	require.Equal(t, http.StatusOK, res.StatusCode)
	var got struct{ Headers http.Header }
	require.NoError(t, json.Unmarshal(body, &got))
	sessionID := got.Headers.Get("Livepeer-Session-Id")
	require.NotEmpty(t, sessionID)

	reserved := sink.ofType(t, EventSessionReserved, 1)[0]
	require.Equal(t, sessionID, reserved["session_id"], "the session the node opened, by the node's own id for it")
	require.Equal(t, runnerID, reserved["runner_id"])
	require.Equal(t, "m1", reserved["member_id"])
	released := sink.ofType(t, EventSessionReleased, 1)[0]
	require.Equal(t, sessionID, released["session_id"])
	require.Equal(t, "completed", released["reason"])
	// Off-chain the node advertises no price, so the session is worth nothing.
	require.Equal(t, false, released["paid"])
	require.Equal(t, "0", released["fee_wei_total"])
}
