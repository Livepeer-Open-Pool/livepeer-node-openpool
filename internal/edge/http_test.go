package edge

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	"github.com/Livepeer-Open-Pool/pool/internal/tunnelclient"
	"github.com/Livepeer-Open-Pool/pool/internal/tunnelconn"
)

// edgeServers is a registry behind its two listeners, as openpool-edge
// serves it: one for members' machines, one for the node.
type edgeServers struct {
	registry *Registry
	admitter *stubAdmitter
	public   *httptest.Server
	runners  *httptest.Server
}

func newEdgeServers(t *testing.T) *edgeServers {
	t.Helper()
	admitter := &stubAdmitter{}
	r, err := NewRegistry(Options{Admitter: admitter, Logger: quiet(), HeartbeatInterval: 50 * time.Millisecond, HeartbeatTTL: 5 * time.Second})
	require.NoError(t, err)
	require.NoError(t, r.SetPrices(map[string]Price{"echo": {Price: "0.50"}}))
	e := &edgeServers{registry: r, admitter: admitter, public: httptest.NewServer(r.PublicHandler()), runners: httptest.NewServer(r.RunnerHandler())}
	t.Cleanup(func() {
		r.Close()
		e.public.Close()
		e.runners.Close()
	})
	return e
}

// app is a member's app: it says what it was asked, so a test can see what
// reached it through the tunnel.
func newApp(t *testing.T) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("/stream", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		for i := range 3 {
			fmt.Fprintf(w, "data: %d\n\n", i)
			w.(http.Flusher).Flush()
			time.Sleep(20 * time.Millisecond)
		}
	})
	mux.HandleFunc("/ws", func(w http.ResponseWriter, req *http.Request) {
		ws, err := (&websocket.Upgrader{}).Upgrade(w, req, nil)
		if err != nil {
			return
		}
		defer ws.Close()
		kind, message, err := ws.ReadMessage()
		if err == nil {
			_ = ws.WriteMessage(kind, append([]byte("echo: "), message...))
		}
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, req *http.Request) {
		body, _ := io.ReadAll(req.Body)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"method": req.Method, "path": req.URL.Path, "query": req.URL.RawQuery, "body": string(body), "headers": req.Header,
		})
	})
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	return server
}

// startRunner runs the tunnel command's client against the edge, as a
// member's machine does, and waits until its tunnel is connected.
func startRunner(t *testing.T, e *edgeServers, target string) (*tunnelclient.Client, context.CancelFunc, <-chan struct{}) {
	t.Helper()
	return startRunnerMode(t, e, target, "single-shot")
}

// startRunnerAs is startRunner for an app of the given mode.
func startRunnerAs(t *testing.T, e *edgeServers, target, mode string) *tunnelclient.Client {
	t.Helper()
	client, _, _ := startRunnerMode(t, e, target, mode)
	return client
}

// runnerDeclaration is what the tests' runner declares to gateways, in the
// shape a gateway that approves runners by their declaration asks for.
const runnerDeclaration = `{"deployment_revision":"sha256:8c70ba7a","endpoints":{"speech":{"path":"/v1/audio/speech"}},"runner_id":"openpool-echo","runtime":{"image":"example/echo@sha256:3eb08106","name":"proxy"}}`

func startRunnerMode(t *testing.T, e *edgeServers, target, mode string) (*tunnelclient.Client, context.CancelFunc, <-chan struct{}) {
	t.Helper()
	client, err := tunnelclient.New(tunnelclient.Config{
		Orchestrator: e.public.URL, Credential: "credential-1", Target: target, Health: "/health",
		App: "echo", Mode: mode, Version: "1.0.0", Capacity: 2, Metadata: runnerDeclaration, Logger: quiet(),
	})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		_ = client.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-stopped
	})
	require.Eventually(t, func() bool {
		runners := e.registry.Runners()
		return len(runners) == 1 && runners[0].Ready
	}, 5*time.Second, 10*time.Millisecond, "the runner registers and connects its tunnel")
	return client, cancel, stopped
}

func TestTheTunnelCommandJoinsAndIsReachedThroughItsTunnel(t *testing.T) {
	e := newEdgeServers(t)
	app := newApp(t)
	client, _, _ := startRunner(t, e, app.URL)
	runnerID := client.RunnerID()

	info := e.registry.Runners()[0]
	require.Equal(t, runnerID, info.RunnerID)
	require.Equal(t, "mbr_1", info.MemberID)
	require.True(t, info.TunnelConnected)
	asked := e.admitter.calls()
	require.Len(t, asked, 1)
	require.Equal(t, "credential-1", asked[0].Credential)
	require.Equal(t, "127.0.0.1", asked[0].RemoteAddr)

	t.Run("a request to the runner's address reaches the app", func(t *testing.T) {
		req, err := http.NewRequest(http.MethodPost, e.runners.URL+"/r/"+runnerID+"/v1/chat/completions?stream=false", strings.NewReader(`{"hello":"world"}`))
		require.NoError(t, err)
		req.Header.Set("Authorization", "Bearer the-customer's-own")
		req.Header.Set("Livepeer-Session-Id", "session-1")
		req.Header.Set("Livepeer-Payment", "tickets")
		req.Header.Set("Livepeer-Segment", "segment")
		req.Header.Set("Livepeer-Probe-Secret", "the pool secret")
		res, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		defer res.Body.Close()
		require.Equal(t, http.StatusOK, res.StatusCode)
		var got struct {
			Method, Path, Query, Body string
			Headers                   http.Header
		}
		require.NoError(t, json.NewDecoder(res.Body).Decode(&got))
		require.Equal(t, "POST", got.Method)
		require.Equal(t, "/v1/chat/completions", got.Path)
		require.Equal(t, "stream=false", got.Query)
		require.Equal(t, `{"hello":"world"}`, got.Body)
		require.Equal(t, "Bearer the-customer's-own", got.Headers.Get("Authorization"), "a customer's own header reaches the app")
		require.Equal(t, "session-1", got.Headers.Get("Livepeer-Session-Id"))
		for _, withheld := range []string{"Livepeer-Payment", "Livepeer-Segment", "Livepeer-Probe-Secret"} {
			require.Empty(t, got.Headers.Values(withheld), "%s must not reach a runner", withheld)
		}
	})

	t.Run("the runner's root is reachable too", func(t *testing.T) {
		res, err := http.Get(e.runners.URL + "/r/" + runnerID)
		require.NoError(t, err)
		defer res.Body.Close()
		var got struct{ Path string }
		require.NoError(t, json.NewDecoder(res.Body).Decode(&got))
		require.Equal(t, "/", got.Path)
	})

	t.Run("a stream arrives as it is sent", func(t *testing.T) {
		res, err := http.Get(e.runners.URL + "/r/" + runnerID + "/stream")
		require.NoError(t, err)
		defer res.Body.Close()
		reader := bufio.NewReader(res.Body)
		started := time.Now()
		first, err := reader.ReadString('\n')
		require.NoError(t, err)
		require.Equal(t, "data: 0\n", first)
		require.Less(t, time.Since(started), 40*time.Millisecond, "the first event is not held back for the rest")
		rest, err := io.ReadAll(reader)
		require.NoError(t, err)
		require.Contains(t, string(rest), "data: 2")
	})

	t.Run("a WebSocket passes", func(t *testing.T) {
		ws, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(e.runners.URL, "http")+"/r/"+runnerID+"/ws", nil)
		require.NoError(t, err)
		defer ws.Close()
		require.NoError(t, ws.WriteMessage(websocket.TextMessage, []byte("hello")))
		_, message, err := ws.ReadMessage()
		require.NoError(t, err)
		require.Equal(t, "echo: hello", string(message))
	})

	t.Run("a runner the edge does not hold is not found", func(t *testing.T) {
		res, err := http.Get(e.runners.URL + "/r/runner_unknown/anything")
		require.NoError(t, err)
		res.Body.Close()
		require.Equal(t, http.StatusNotFound, res.StatusCode)
	})

	t.Run("the members' listener does not serve runners' addresses", func(t *testing.T) {
		res, err := http.Get(e.public.URL + "/r/" + runnerID + "/anything")
		require.NoError(t, err)
		res.Body.Close()
		require.Equal(t, http.StatusNotFound, res.StatusCode)
	})
}

func TestADroppedTunnelIsReconnectedUnderTheSameRegistration(t *testing.T) {
	e := newEdgeServers(t)
	app := newApp(t)
	client, _, _ := startRunner(t, e, app.URL)
	runnerID := client.RunnerID()

	client.DropTunnel()
	require.Eventually(t, func() bool { return !e.registry.Runners()[0].TunnelConnected }, 2*time.Second, 5*time.Millisecond)

	// While it is down the runner is registered and cannot take work.
	res, err := http.Get(e.runners.URL + "/r/" + runnerID + "/anything")
	require.NoError(t, err)
	body, _ := io.ReadAll(res.Body)
	res.Body.Close()
	require.Equal(t, http.StatusBadGateway, res.StatusCode)
	require.Equal(t, "runner tunnel not connected\n", string(body))
	require.False(t, e.registry.Runners()[0].Ready)

	require.Eventually(t, func() bool { return e.registry.Runners()[0].Ready }, 5*time.Second, 10*time.Millisecond)
	require.Equal(t, runnerID, e.registry.Runners()[0].RunnerID)
	require.Len(t, e.admitter.calls(), 1, "reconnecting a tunnel is not a registration")
	res, err = http.Get(e.runners.URL + "/r/" + runnerID + "/anything")
	require.NoError(t, err)
	res.Body.Close()
	require.Equal(t, http.StatusOK, res.StatusCode)
}

func TestStoppingTheTunnelCommandUnregisters(t *testing.T) {
	e := newEdgeServers(t)
	app := newApp(t)
	_, stop, stopped := startRunner(t, e, app.URL)

	stop()
	<-stopped

	require.Empty(t, e.registry.Runners())
}

func TestARunnerTheEdgeForgotRegistersAgain(t *testing.T) {
	e := newEdgeServers(t)
	app := newApp(t)
	client, _, _ := startRunner(t, e, app.URL)
	first, secret := client.Registration()

	// As after an edge restart, or an eviction: the registration is gone.
	require.NoError(t, e.registry.Unregister(first, secret))

	require.Eventually(t, func() bool {
		runners := e.registry.Runners()
		return len(runners) == 1 && runners[0].RunnerID != first && runners[0].Ready
	}, 10*time.Second, 20*time.Millisecond)
	require.Len(t, e.admitter.calls(), 2, "the pool service is asked again")
}

func TestASecondTunnelReplacesTheFirst(t *testing.T) {
	e := newEdgeServers(t)
	resp, err := e.registry.Heartbeat(registration(), "c", "")
	require.NoError(t, err)
	dial := func() *websocket.Conn {
		dialer := websocket.Dialer{Subprotocols: []string{tunnelconn.Protocol}}
		ws, res, err := dialer.Dial("ws"+strings.TrimPrefix(e.public.URL, "http")+"/runners/"+resp.RunnerID+"/tunnel", http.Header{"Authorization": {resp.HeartbeatSecret}})
		require.NoError(t, err)
		require.Equal(t, tunnelconn.Protocol, res.Header.Get("Sec-WebSocket-Protocol"))
		return ws
	}

	first := dial()
	defer first.Close()
	require.Eventually(t, func() bool { return e.registry.Runners()[0].TunnelConnected }, time.Second, 5*time.Millisecond)
	second := dial()
	defer second.Close()

	// The first is closed by the edge; the runner still has a tunnel.
	_ = first.SetReadDeadline(time.Now().Add(2 * time.Second))
	for {
		if _, _, err := first.ReadMessage(); err != nil {
			require.NotContains(t, err.Error(), "i/o timeout", "the replaced tunnel is closed, not left open")
			break
		}
	}
	require.True(t, e.registry.Runners()[0].TunnelConnected)
}

func TestATunnelNeedsTheRunnersHeartbeatSecret(t *testing.T) {
	e := newEdgeServers(t)
	resp, err := e.registry.Heartbeat(registration(), "credential-1", "")
	require.NoError(t, err)
	dial := func(runnerID, auth string) int {
		dialer := websocket.Dialer{Subprotocols: []string{tunnelconn.Protocol}}
		ws, res, err := dialer.Dial("ws"+strings.TrimPrefix(e.public.URL, "http")+"/runners/"+runnerID+"/tunnel", http.Header{"Authorization": {auth}})
		if err == nil {
			ws.Close()
			return http.StatusSwitchingProtocols
		}
		require.NotNil(t, res, "a refusal is an ordinary HTTP answer")
		return res.StatusCode
	}

	require.Equal(t, http.StatusUnauthorized, dial(resp.RunnerID, "credential-1"))
	require.Equal(t, http.StatusUnauthorized, dial(resp.RunnerID, ""))
	require.Equal(t, http.StatusNotFound, dial("runner_unknown", resp.HeartbeatSecret))
	require.False(t, e.registry.Runners()[0].TunnelConnected)
}

func TestRefusalsOverHTTPArePlainText(t *testing.T) {
	e := newEdgeServers(t)
	e.admitter.answer = func(AdmissionRequest) (*AdmissionResponse, error) {
		return &AdmissionResponse{Allow: false, Reason: "this machine is not assigned echo"}, nil
	}
	post := func(path, auth, body string) (int, string) {
		req, err := http.NewRequest(http.MethodPost, e.public.URL+path, strings.NewReader(body))
		require.NoError(t, err)
		req.Header.Set("Authorization", auth)
		res, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		defer res.Body.Close()
		text, _ := io.ReadAll(res.Body)
		return res.StatusCode, strings.TrimSpace(string(text))
	}

	status, text := post("/runners/heartbeat", "credential-1", `{"app":"echo","tunnel":true}`)
	require.Equal(t, http.StatusForbidden, status)
	require.Equal(t, "this machine is not assigned echo", text, "the member's own log shows why")

	status, text = post("/runners/heartbeat", "", `{"app":"echo","tunnel":true}`)
	require.Equal(t, http.StatusUnauthorized, status)
	require.Equal(t, "registration requires a credential", text)

	status, _ = post("/runners/heartbeat", "credential-1", `not json`)
	require.Equal(t, http.StatusBadRequest, status)

	status, text = post("/runners/runner_unknown/unregister", "x", "")
	require.Equal(t, http.StatusNotFound, status)
	require.Equal(t, "runner not found", text)

	// What the runner sent as its price is not read, whatever it is.
	e.admitter.answer = nil
	status, _ = post("/runners/heartbeat", "credential-1", `{"app":"echo","tunnel":true,"price_info":{"price":"","currency":"usd","unit":"720p"}}`)
	require.Equal(t, http.StatusOK, status)
}

func TestTheEdgeSaysItIsUp(t *testing.T) {
	e := newEdgeServers(t)
	res, err := http.Get(e.public.URL + "/healthz")
	require.NoError(t, err)
	defer res.Body.Close()
	require.Equal(t, http.StatusOK, res.StatusCode)
}

// A member's credential goes to the orchestrator in every heartbeat. The
// tunnel command sends it only to a server whose certificate it can check,
// unless it is told not to check.
func TestTheTunnelCommandChecksTheOrchestratorsCertificate(t *testing.T) {
	admitter := &stubAdmitter{}
	r, err := NewRegistry(Options{Admitter: admitter, Logger: quiet(), HeartbeatInterval: 50 * time.Millisecond, HeartbeatTTL: 5 * time.Second})
	require.NoError(t, err)
	require.NoError(t, r.SetPrices(map[string]Price{"echo": {Price: "0.50"}}))
	// An orchestrator whose certificate no authority signed.
	public := httptest.NewTLSServer(r.PublicHandler())
	t.Cleanup(func() { r.Close(); public.Close() })
	app := newApp(t)

	run := func(insecure bool, log io.Writer) {
		client, err := tunnelclient.New(tunnelclient.Config{
			Orchestrator: public.URL, Credential: "credential-1", Target: app.URL, Health: "/health",
			App: "echo", Mode: "single-shot", Version: "1.0.0", Capacity: 1, InsecureTLS: insecure,
			Logger: slog.New(slog.NewTextHandler(log, nil)),
		})
		require.NoError(t, err)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() { defer close(done); _ = client.Run(ctx) }()
		t.Cleanup(func() { cancel(); <-done })
	}

	var said syncBuffer
	run(false, &said)
	require.Eventually(t, func() bool { return strings.Contains(said.String(), "certificate") }, 10*time.Second, 20*time.Millisecond,
		"the command says why it cannot register")
	require.Empty(t, r.Runners(), "and nothing of the member's has reached the server")
	require.Empty(t, admitter.calls(), "the credential least of all")

	run(true, io.Discard)
	require.Eventually(t, func() bool { return len(r.Runners()) == 1 && r.Runners()[0].TunnelConnected }, 10*time.Second, 20*time.Millisecond)
}
