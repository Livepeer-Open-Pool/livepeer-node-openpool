package edge

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// fakeNode answers the heartbeat as livepeer/node does, as far as the edge
// depends on it: a bootstrap secret registers a runner, the credential it is
// given keeps it registered, sequence numbers must rise, and a credential it
// does not know is refused. node_real_test.go checks the same against the
// real thing.
type fakeNode struct {
	t      *testing.T
	server *httptest.Server

	mu           sync.Mutex
	bootstrap    string
	runnerID     string
	credential   string
	seq          *uint64
	registered   int
	unregistered int
	heartbeats   []nodeHeartbeat
	auths        []string
	sessions     map[string][]string // by app id, returned in each answer
	discovery    string              // what GET /discovery answers; empty is an empty list
	publicHost   string              // when set, only requests for this host are answered, as by a node with a ServiceURL
	refuse       int                 // answer every heartbeat with this status
}

func newFakeNode(t *testing.T) *fakeNode {
	t.Helper()
	n := &fakeNode{t: t, bootstrap: "bootstrap-secret", sessions: map[string][]string{}}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /runners/heartbeat", n.heartbeat)
	mux.HandleFunc("POST /runners/{runner_id}/unregister", n.unregister)
	mux.HandleFunc("GET /discovery", func(w http.ResponseWriter, _ *http.Request) {
		n.mu.Lock()
		defer n.mu.Unlock()
		if n.discovery == "" {
			_, _ = w.Write([]byte("[]"))
			return
		}
		_, _ = w.Write([]byte(n.discovery))
	})
	n.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		n.mu.Lock()
		host := n.publicHost
		n.mu.Unlock()
		if host != "" && req.Host != host {
			http.Error(w, `{"error":"route not found"}`, http.StatusNotFound)
			return
		}
		mux.ServeHTTP(w, req)
	}))
	t.Cleanup(n.server.Close)
	return n
}

func (n *fakeNode) heartbeat(w http.ResponseWriter, req *http.Request) {
	var body nodeHeartbeat
	require.NoError(n.t, json.NewDecoder(req.Body).Decode(&body))
	auth := req.Header.Get("Authorization")
	n.mu.Lock()
	defer n.mu.Unlock()
	n.heartbeats = append(n.heartbeats, body)
	n.auths = append(n.auths, auth)
	fail := func(status int, extra map[string]any) {
		w.WriteHeader(status)
		answer := map[string]any{"error": http.StatusText(status)}
		for k, v := range extra {
			answer[k] = v
		}
		_ = json.NewEncoder(w).Encode(answer)
	}
	if n.refuse != 0 {
		fail(n.refuse, nil)
		return
	}
	answer := map[string]any{"heartbeat_interval": "5s", "heartbeat_ttl": "30s"}
	switch {
	case body.RunnerID == "" && auth == n.bootstrap:
		n.registered++
		n.runnerID, n.credential, n.seq = fmt.Sprintf("app-%d", n.registered), fmt.Sprintf("credential-%d", n.registered), nil
		answer["heartbeat_secret"] = n.credential
	case body.RunnerID != "" && body.RunnerID == n.runnerID && auth == n.credential:
		if n.seq != nil && (body.Seq == nil || *body.Seq <= *n.seq) {
			fail(http.StatusConflict, map[string]any{"seq": *n.seq})
			return
		}
		n.seq = body.Seq
		answer["seq"] = body.Seq
	default:
		fail(http.StatusUnauthorized, nil)
		return
	}
	answer["runner_id"] = n.runnerID
	apps := []map[string]any{}
	for _, app := range body.Apps {
		sessions := n.sessions[app.ID]
		if sessions == nil {
			sessions = []string{}
		}
		apps = append(apps, map[string]any{"id": app.ID, "status": app.Status, "session_ids": sessions})
	}
	// An app left out of the heartbeat that still has sessions is draining.
	listed := map[string]bool{}
	for _, app := range body.Apps {
		listed[app.ID] = true
	}
	for id, sessions := range n.sessions {
		if !listed[id] && len(sessions) > 0 {
			apps = append(apps, map[string]any{"id": id, "status": "draining", "session_ids": sessions})
		}
	}
	answer["apps"] = apps
	_ = json.NewEncoder(w).Encode(answer)
}

func (n *fakeNode) unregister(w http.ResponseWriter, req *http.Request) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if req.PathValue("runner_id") != n.runnerID || req.Header.Get("Authorization") != n.credential {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	n.unregistered++
	n.runnerID, n.credential = "", ""
	w.WriteHeader(http.StatusOK)
}

// restart is the node losing everything it knew, as when its process restarts.
func (n *fakeNode) restart() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.runnerID, n.credential, n.seq = "", "", nil
}

func (n *fakeNode) last() (nodeHeartbeat, string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	require.NotEmpty(n.t, n.heartbeats)
	return n.heartbeats[len(n.heartbeats)-1], n.auths[len(n.auths)-1]
}

func (n *fakeNode) count() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return len(n.heartbeats)
}

func newTestRegistrar(t *testing.T, r *Registry, node *fakeNode) *Registrar {
	t.Helper()
	registrar, err := NewRegistrar(r, NodeOptions{URL: node.server.URL, BootstrapSecret: node.bootstrap, RunnerBaseURL: "http://edge:8946/", Version: "openpool-edge/test", Logger: quiet()})
	require.NoError(t, err)
	return registrar
}

// admitAs registers a runner in the given state and returns its id.
func admitAs(t *testing.T, r *Registry, admitter *stubAdmitter, state string, change func(*HeartbeatRequest)) string {
	t.Helper()
	admitter.answer = func(AdmissionRequest) (*AdmissionResponse, error) {
		return &AdmissionResponse{Allow: true, MemberID: "m1", MaxRunners: 100, State: state}, nil
	}
	req := registration()
	if change != nil {
		change(&req)
	}
	resp, err := r.Heartbeat(req, "c", "")
	require.NoError(t, err)
	return resp.RunnerID
}

func TestTheNodeIsToldOnlyActiveRunners(t *testing.T) {
	r, admitter, _ := newTestRegistry(t)
	node := newFakeNode(t)
	registrar := newTestRegistrar(t, r, node)
	active := admitAs(t, r, admitter, StateActive, func(h *HeartbeatRequest) {
		h.Metadata = `{"model":"x"}`
		h.GPU = &GPU{ID: "0", Name: "RTX 4090", VRAMMB: 24564}
	})
	admitAs(t, r, admitter, StateProbation, nil)
	suspended := admitAs(t, r, admitter, StateSuspended, nil)

	require.True(t, registrar.Beat(context.Background()), "a registration is followed at once by the heartbeat that confirms it")

	first, auth := node.last()
	require.Equal(t, "bootstrap-secret", auth, "the bootstrap secret is sent as it is, not as a bearer token")
	require.Empty(t, first.RunnerID)
	require.Nil(t, first.Seq)
	require.Equal(t, "openpool-edge/test", first.Version)
	require.Equal(t, []nodeApp{{
		ID:        active,
		RunnerURL: "http://edge:8946/r/" + active,
		Version:   "1.0.0",
		Metadata:  `{"model":"x"}`,
		GPU:       &GPU{ID: "0", Name: "RTX 4090", VRAMMB: 24564},
		// Active, and its tunnel is not connected: registered, and not offered.
		Status:    "unavailable",
		Mode:      ModeSingleShot,
		App:       "echo",
		Capacity:  2,
		PriceInfo: nodePrice{Price: "0.50", Currency: "usd", Unit: "hour"},
	}}, first.Apps)
	require.True(t, registrar.Registered())

	t.Run("a state change is in the next heartbeat", func(t *testing.T) {
		require.NoError(t, r.SetState(suspended, StateActive, "passed its tests"))
		require.NoError(t, r.SetState(active, StateSuspended, "failed its tests"))
		require.False(t, registrar.Beat(context.Background()))
		beat, _ := node.last()
		require.Len(t, beat.Apps, 1)
		require.Equal(t, suspended, beat.Apps[0].ID)
	})

	t.Run("with no active runner the node is told an empty list, not nothing", func(t *testing.T) {
		require.NoError(t, r.SetState(suspended, StateProbation, ""))
		registrar.Beat(context.Background())
		beat, _ := node.last()
		raw, err := json.Marshal(beat)
		require.NoError(t, err)
		require.Contains(t, string(raw), `"apps":[]`, "a missing list would be read as an old-style heartbeat for one app")
	})
}

func TestHeartbeatsAfterTheRegistrationUseItsCredentialAndARisingSequence(t *testing.T) {
	r, _, _ := newTestRegistry(t)
	node := newFakeNode(t)
	registrar := newTestRegistrar(t, r, node)

	require.True(t, registrar.Beat(context.Background()))
	require.False(t, registrar.Beat(context.Background()))
	require.False(t, registrar.Beat(context.Background()))

	second, auth := node.last()
	require.Equal(t, "credential-1", auth)
	require.Equal(t, "app-1", second.RunnerID)
	require.NotNil(t, second.Seq)
	require.Equal(t, uint64(2), *second.Seq)
	require.Equal(t, 1, node.registered)
}

func TestANodeThatForgotTheEdgeIsRegisteredWithAgain(t *testing.T) {
	r, admitter, _ := newTestRegistry(t)
	node := newFakeNode(t)
	registrar := newTestRegistrar(t, r, node)
	active := admitAs(t, r, admitter, StateActive, nil)
	registrar.Beat(context.Background())
	registrar.Beat(context.Background())

	node.restart()

	require.True(t, registrar.Beat(context.Background()), "the refusal is followed at once by a registration")
	require.False(t, registrar.Registered())
	require.True(t, registrar.Beat(context.Background()))
	require.True(t, registrar.Registered())
	beat, auth := node.last()
	require.Equal(t, "bootstrap-secret", auth)
	require.Len(t, beat.Apps, 1)
	require.Equal(t, active, beat.Apps[0].ID, "the runner is the same one: its tunnel and registration were never touched")
	require.Len(t, admitter.calls(), 1)
	require.Equal(t, 2, node.registered)
}

func TestASequenceTheNodeHasPassedIsCaughtUpWith(t *testing.T) {
	r, _, _ := newTestRegistry(t)
	node := newFakeNode(t)
	registrar := newTestRegistrar(t, r, node)
	registrar.Beat(context.Background())
	registrar.Beat(context.Background())
	ahead := uint64(41)
	node.mu.Lock()
	node.seq = &ahead
	node.mu.Unlock()

	require.True(t, registrar.Beat(context.Background()), "a conflict is followed at once by a heartbeat above the node's number")
	require.False(t, registrar.Beat(context.Background()))

	beat, _ := node.last()
	require.Equal(t, uint64(42), *beat.Seq)
}

func TestTheNodesAccountOfSessionsIsTheRunnersAccount(t *testing.T) {
	r, admitter, _ := newTestRegistry(t)
	node := newFakeNode(t)
	registrar := newTestRegistrar(t, r, node)
	id := admitAs(t, r, admitter, StateActive, nil)
	registrar.Beat(context.Background())

	node.mu.Lock()
	node.sessions[id] = []string{"s1", "s2"}
	node.mu.Unlock()
	registrar.Beat(context.Background())
	info := r.Runners()[0]
	require.Equal(t, []string{"s1", "s2"}, info.SessionIDs)
	require.Equal(t, 2, info.CapacityUsed)

	// Suspended, it drains: the node goes on listing its sessions until they end.
	require.NoError(t, r.SetState(id, StateSuspended, "upgrade"))
	registrar.Beat(context.Background())
	beat, _ := node.last()
	require.Empty(t, beat.Apps)
	require.Equal(t, 2, r.Runners()[0].CapacityUsed, "a suspended runner's sessions are still running")

	node.mu.Lock()
	node.sessions[id] = nil
	node.mu.Unlock()
	registrar.Beat(context.Background())
	require.Zero(t, r.Runners()[0].CapacityUsed, "drained: the pool service can now remove it")
	require.Empty(t, r.Runners()[0].SessionIDs)
}

func TestAHeartbeatTheNodeRefusesChangesNothing(t *testing.T) {
	r, admitter, _ := newTestRegistry(t)
	node := newFakeNode(t)
	registrar := newTestRegistrar(t, r, node)
	admitAs(t, r, admitter, StateActive, nil)

	node.mu.Lock()
	node.refuse = http.StatusBadRequest
	node.mu.Unlock()
	require.False(t, registrar.Beat(context.Background()))
	require.False(t, registrar.Registered())

	node.mu.Lock()
	node.refuse = 0
	node.mu.Unlock()
	require.True(t, registrar.Beat(context.Background()))
	require.True(t, registrar.Registered())

	// A node that is not there at all is no different.
	node.server.Close()
	require.False(t, registrar.Beat(context.Background()))
	require.Len(t, r.Runners(), 1, "members' runners stay registered with the edge while the node is away")
}

func TestRunTellsTheNodeOfAChangeAtOnceAndUnregistersWhenStopped(t *testing.T) {
	r, admitter, _ := newTestRegistry(t)
	node := newFakeNode(t)
	registrar, err := NewRegistrar(r, NodeOptions{URL: node.server.URL, BootstrapSecret: node.bootstrap, RunnerBaseURL: "http://edge:8946", Logger: quiet(), Interval: time.Hour})
	require.NoError(t, err)
	ctx, stop := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		registrar.Run(ctx)
	}()
	// The registration and the heartbeat that confirms it, with no wait between.
	require.Eventually(t, func() bool { return node.count() >= 2 }, 2*time.Second, 5*time.Millisecond)

	id := admitAs(t, r, admitter, StateProbation, nil)
	require.NoError(t, r.SetState(id, StateActive, "passed"))

	// The interval is an hour: only the change can have caused this heartbeat.
	require.Eventually(t, func() bool {
		beat, _ := node.last()
		return len(beat.Apps) == 1 && beat.Apps[0].ID == id
	}, 2*time.Second, 5*time.Millisecond)

	stop()
	<-stopped
	node.mu.Lock()
	defer node.mu.Unlock()
	require.Equal(t, 1, node.unregistered)
}

func TestARegistrarNeedsTheNodesAddressAndSecret(t *testing.T) {
	r, _, _ := newTestRegistry(t)
	good := NodeOptions{URL: "http://orchestrator:8935", BootstrapSecret: "s", RunnerBaseURL: "http://edge:8946"}
	_, err := NewRegistrar(r, good)
	require.NoError(t, err)
	for name, change := range map[string]func(*NodeOptions){
		"no node":          func(o *NodeOptions) { o.URL = "" },
		"a relative node":  func(o *NodeOptions) { o.URL = "orchestrator:8935" },
		"no runner base":   func(o *NodeOptions) { o.RunnerBaseURL = "" },
		"no bootstrap key": func(o *NodeOptions) { o.BootstrapSecret = "" },
	} {
		opts := good
		change(&opts)
		_, err := NewRegistrar(r, opts)
		require.Error(t, err, name)
	}
}
