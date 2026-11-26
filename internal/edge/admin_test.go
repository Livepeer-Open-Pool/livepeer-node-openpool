package edge

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Livepeer-Open-Pool/pool/internal/core"
	"github.com/Livepeer-Open-Pool/pool/internal/orchestrator"
)

// The first of these tests use the pool service's own client, the one it
// has always driven the fork's orchestrator with. That it works against the
// edge with nothing but another address is what the edge is for.

func newAdmin(t *testing.T, round RoundSource) (*Registry, *stubAdmitter, *orchestrator.Client, *httptest.Server) {
	t.Helper()
	r, admitter, _ := newTestRegistry(t)
	server := httptest.NewServer(r.AdminHandler(round))
	t.Cleanup(server.Close)
	client, err := orchestrator.New(server.URL)
	require.NoError(t, err)
	return r, admitter, client, server
}

func TestThePoolServicesClientDrivesTheEdge(t *testing.T) {
	r, admitter, client, _ := newAdmin(t, func(context.Context) (int64, error) { return 4412, nil })
	ctx := context.Background()

	t.Run("prices, as the catalog has them", func(t *testing.T) {
		require.NoError(t, client.SetPrices(ctx, map[string]core.Price{
			"echo":            {Amount: "0.03", Unit: "hour"},
			"flux/schnell":    {Amount: "0.002", Unit: "fixed"},
			"vllm/qwen2.5-7b": {Amount: "1", Unit: "hour"},
		}))
		// The price reaches a runner that registers next.
		resp, err := r.Heartbeat(HeartbeatRequest{App: "flux/schnell", Tunnel: true}, "c", "")
		require.NoError(t, err)
		require.Equal(t, &Price{Price: "0.002", Currency: "usd", Unit: "fixed"}, resp.PriceInfo)
		require.NoError(t, r.Unregister(resp.RunnerID, resp.HeartbeatSecret))
	})

	t.Run("a price the node would refuse leaves the table as it was", func(t *testing.T) {
		err := client.SetPrices(ctx, map[string]core.Price{"echo": {Amount: "9", Unit: "hour"}, "video": {Amount: "1", Unit: "720p"}})
		var invalid *core.Error
		require.ErrorAs(t, err, &invalid)
		require.Equal(t, core.Invalid, invalid.Kind)
		require.Contains(t, invalid.Message, `app "video"`)
		resp, err := r.Heartbeat(registration(), "c", "")
		require.NoError(t, err)
		require.Equal(t, "0.03", resp.PriceInfo.Price.String())
		require.NoError(t, r.Unregister(resp.RunnerID, resp.HeartbeatSecret))
	})

	id := admitAs(t, r, admitter, StateProbation, nil)
	other := admitAs(t, r, admitter, StateProbation, nil)

	t.Run("the runners, in every state", func(t *testing.T) {
		runners, err := client.Runners(ctx)
		require.NoError(t, err)
		require.Len(t, runners, 2)
		byID := map[string]core.OrchRunner{}
		for _, run := range runners {
			byID[run.RunnerID] = run
		}
		got := byID[id]
		require.Equal(t, "m1", got.MemberID)
		require.Equal(t, core.StateProbation, got.State)
		require.Equal(t, "echo", got.App)
		require.Equal(t, "single-shot", got.Mode)
		require.Equal(t, "1.0.0", got.Version)
		require.Equal(t, 2, got.Capacity)
		require.Equal(t, 2, got.CapacityRegistered)
		require.True(t, got.Tunnel)
		require.False(t, got.Static)
		require.NotZero(t, got.RegisteredAtMs)
		require.NotNil(t, got.SessionIDs)
	})

	t.Run("a runner's state", func(t *testing.T) {
		require.NoError(t, client.SetState(ctx, id, core.StateActive, "passed its test"))
		require.Equal(t, StateActive, stateOf(t, r, id))
		require.NoError(t, client.SetState(ctx, id, core.StateSuspended, "failed its tests"))
		require.Equal(t, StateSuspended, stateOf(t, r, id))

		var problem *core.Error
		require.ErrorAs(t, client.SetState(ctx, "runner_unknown", core.StateActive, ""), &problem)
		require.Equal(t, core.NotFound, problem.Kind)
		require.ErrorAs(t, client.SetState(ctx, id, "trusted", ""), &problem)
		require.Equal(t, core.Invalid, problem.Kind)
		require.Equal(t, StateSuspended, stateOf(t, r, id))
	})

	t.Run("evicting a runner", func(t *testing.T) {
		require.NoError(t, client.EvictRunner(ctx, other, "replaced by a new registration"))
		require.Len(t, r.Runners(), 1)
		var problem *core.Error
		require.ErrorAs(t, client.EvictRunner(ctx, other, "again"), &problem)
		require.Equal(t, core.NotFound, problem.Kind)
	})

	t.Run("evicting a member", func(t *testing.T) {
		admitAs(t, r, admitter, StateActive, nil)
		admitter.answer = func(AdmissionRequest) (*AdmissionResponse, error) {
			return &AdmissionResponse{Allow: true, MemberID: "m2"}, nil
		}
		kept, err := r.Heartbeat(registration(), "c", "")
		require.NoError(t, err)

		require.NoError(t, client.EvictMember(ctx, "m1", "banned"))

		runners := r.Runners()
		require.Len(t, runners, 1, "both of m1's runners are gone, and no one else's")
		require.Equal(t, kept.RunnerID, runners[0].RunnerID)
		var problem *core.Error
		require.ErrorAs(t, client.EvictMember(ctx, "m1", "again"), &problem)
		require.Equal(t, core.NotFound, problem.Kind)
	})

	t.Run("the round", func(t *testing.T) {
		round, err := client.CurrentRound(ctx)
		require.NoError(t, err)
		require.Equal(t, int64(4412), round)
	})
}

func stateOf(t *testing.T, r *Registry, runnerID string) string {
	t.Helper()
	for _, run := range r.Runners() {
		if run.RunnerID == runnerID {
			return run.State
		}
	}
	t.Fatalf("runner %s is not registered", runnerID)
	return ""
}

func TestAnEvictedRunnersSecretNoLongerWorks(t *testing.T) {
	r, _, _ := newTestRegistry(t)
	resp, err := r.Heartbeat(registration(), "c", "")
	require.NoError(t, err)

	require.NoError(t, r.Evict(resp.RunnerID, "banned"))

	req := registration()
	req.RunnerID = resp.RunnerID
	_, err = r.Heartbeat(req, resp.HeartbeatSecret, "")
	requireRefused(t, err, http.StatusNotFound, "runner not found")
	requireRefused(t, r.AuthorizeTunnel(resp.RunnerID, resp.HeartbeatSecret), http.StatusNotFound, "runner not found")
}

func TestEvictingClosesTheRunnersTunnelAndItAsksToJoinAgain(t *testing.T) {
	e := newEdgeServers(t)
	app := newApp(t)
	client, _, _ := startRunner(t, e, app.URL)
	first := client.RunnerID()

	// The pool service now refuses the member, as it does after a ban.
	e.admitter.answer = func(AdmissionRequest) (*AdmissionResponse, error) {
		return &AdmissionResponse{Allow: false, Reason: "this member is banned"}, nil
	}
	require.NoError(t, e.registry.Evict(first, "banned"))

	require.Empty(t, e.registry.Runners())
	require.Eventually(t, func() bool { return len(e.admitter.calls()) >= 2 }, 10*time.Second, 20*time.Millisecond, "the tunnel command asks to join again, and the pool service is asked")
	require.Empty(t, e.registry.Runners(), "and is refused")
}

func TestAdminRequestsThatAreNotWhatTheContractSays(t *testing.T) {
	_, _, _, server := newAdmin(t, nil)
	post := func(path string, form url.Values) (int, string) {
		res, err := http.PostForm(server.URL+path, form)
		require.NoError(t, err)
		defer res.Body.Close()
		body, _ := io.ReadAll(res.Body)
		return res.StatusCode, strings.TrimSpace(string(body))
	}

	status, text := post("/liveRunner/setState", url.Values{"runner_id": {"runner_a"}})
	require.Equal(t, http.StatusBadRequest, status)
	require.Equal(t, "runner_id and state are required", text)

	status, text = post("/liveRunner/evict", url.Values{"reason": {"none named"}})
	require.Equal(t, http.StatusBadRequest, status)
	require.Equal(t, "give runner_id or member_id, not both", text)
	status, _ = post("/liveRunner/evict", url.Values{"runner_id": {"runner_a"}, "member_id": {"m1"}})
	require.Equal(t, http.StatusBadRequest, status)

	res, err := http.Post(server.URL+"/liveRunner/prices", "application/json", strings.NewReader(`{"apps": [`))
	require.NoError(t, err)
	res.Body.Close()
	require.Equal(t, http.StatusBadRequest, res.StatusCode)

	// A number where the pool service sends text is a price all the same.
	res, err = http.Post(server.URL+"/liveRunner/prices", "application/json", strings.NewReader(`{"apps": {"echo": {"price": 0.5, "unit": "hour"}}}`))
	require.NoError(t, err)
	res.Body.Close()
	require.Equal(t, http.StatusNoContent, res.StatusCode)

	// With no chain there is no round, and the answer says so.
	res, err = http.Get(server.URL + "/currentRound")
	require.NoError(t, err)
	res.Body.Close()
	require.Equal(t, http.StatusServiceUnavailable, res.StatusCode)
}

func TestTheRoundIsReadFromTheNodesMetrics(t *testing.T) {
	const onChain = `# HELP livepeer_build_info Build information.
# TYPE livepeer_build_info gauge
livepeer_build_info{component="orchestrator",revision="889d0fa",version="v1.0.10"} 1
# HELP livepeer_chain_snapshot_round Round of the last chain snapshot.
# TYPE livepeer_chain_snapshot_round gauge
livepeer_chain_snapshot_round{component="orchestrator"} 4412
livepeer_chain_snapshot_round_other{component="orchestrator"} 7
livepeer_chain_snapshot_block{component="orchestrator"} 2.2334455e+07
`
	cases := []struct {
		name, metrics string
		status        int
		round         int64
		problem       string
	}{
		{"on-chain", onChain, http.StatusOK, 4412, ""},
		{"without labels", "livepeer_chain_snapshot_round 12\n", http.StatusOK, 12, ""},
		{"in scientific notation", "livepeer_chain_snapshot_round{component=\"orchestrator\"} 1.2e+04\n", http.StatusOK, 12000, ""},
		{"off-chain", "livepeer_runners{component=\"orchestrator\"} 1\n", http.StatusOK, 0, "reports no round"},
		{"before the node has seen the chain", "livepeer_chain_snapshot_round{component=\"orchestrator\"} 0\n", http.StatusOK, 0, "has not seen the chain"},
		{"not a whole number", "livepeer_chain_snapshot_round{component=\"orchestrator\"} 4412.5\n", http.StatusOK, 0, "not a whole number"},
		{"metrics down", "", http.StatusInternalServerError, 0, "answered 500"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				require.Equal(t, "/metrics", req.URL.Path)
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.metrics)
			}))
			defer node.Close()
			source, err := NodeRound(node.URL)
			require.NoError(t, err)
			round, err := source(context.Background())
			if tc.problem != "" {
				require.ErrorContains(t, err, tc.problem)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.round, round)
		})
	}
	_, err := NodeRound("orchestrator:8936")
	require.Error(t, err)
}
