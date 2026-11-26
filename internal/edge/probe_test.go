package edge

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Livepeer-Open-Pool/pool/internal/core"
	"github.com/Livepeer-Open-Pool/pool/internal/orchestrator"
)

const testPoolSecret = "the-pool-secret"

// probeEdge is an edge with a member's runner joined to it on probation, and
// the listener the pool service tests runners through.
type probeEdge struct {
	*edgeServers
	admin    *httptest.Server
	prober   *orchestrator.Prober
	runnerID string
	runner   core.OrchRunner
}

func newProbeEdge(t *testing.T, mode string) *probeEdge {
	t.Helper()
	admitter := &stubAdmitter{}
	r, err := NewRegistry(Options{Admitter: admitter, PublicURL: "https://orch.example", PoolSecret: testPoolSecret, Logger: quiet(), HeartbeatInterval: 50 * time.Millisecond, HeartbeatTTL: 5 * time.Second})
	require.NoError(t, err)
	require.NoError(t, r.SetPrices(map[string]Price{"echo": {Price: "0.50"}}))
	e := &edgeServers{registry: r, admitter: admitter, public: httptest.NewServer(r.PublicHandler()), runners: httptest.NewServer(r.RunnerHandler())}
	admin := httptest.NewServer(r.AdminHandler(nil))
	t.Cleanup(func() {
		r.Close()
		e.public.Close()
		e.runners.Close()
		admin.Close()
	})
	app := newApp(t)
	client := startRunnerAs(t, e, app.URL, mode)
	prober, err := orchestrator.NewProber(admin.URL, testPoolSecret, false)
	require.NoError(t, err)
	return &probeEdge{edgeServers: e, admin: admin, prober: prober, runnerID: client.RunnerID(), runner: core.OrchRunner{RunnerID: client.RunnerID(), Mode: mode}}
}

// seenByApp is what the test app says it was asked.
type seenByApp struct {
	Method, Path, Query, Body string
	Headers                   http.Header
}

func (p *probeEdge) request(t *testing.T, method, path string, header http.Header, body string) (int, string) {
	t.Helper()
	req, err := http.NewRequest(method, p.admin.URL+path, strings.NewReader(body))
	require.NoError(t, err)
	for name, values := range header {
		req.Header[name] = values
	}
	res, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer res.Body.Close()
	text, _ := io.ReadAll(res.Body)
	return res.StatusCode, string(text)
}

func withSecret(secret string) http.Header { return http.Header{probeHeader: {secret}} }

func TestThePoolServicesProberTestsARunnerOnProbation(t *testing.T) {
	p := newProbeEdge(t, core.ModeSingleShot)
	require.Equal(t, StateProbation, p.registry.Runners()[0].State)

	t.Run("a test that passes", func(t *testing.T) {
		outcome := p.prober.Probe(context.Background(), p.runner, core.Test{
			Method: "POST", Path: "/v1/chat/completions", BodyKind: core.BodyJSON, Body: `{"prompt":"hello"}`,
			ExpectStatus: 200, ExpectContentType: "application/json",
			ExpectJSON: []core.JSONCheck{{Path: "path", Is: core.JSONEqual, Value: "/v1/chat/completions"}, {Path: "body", Is: core.JSONNotEmpty}},
			TimeoutMs:  5000,
		})
		require.True(t, outcome.OK, outcome.Detail)
	})

	t.Run("a test that fails says why", func(t *testing.T) {
		outcome := p.prober.Probe(context.Background(), p.runner, core.Test{Method: "GET", Path: "/anything", ExpectStatus: 201, TimeoutMs: 5000})
		require.False(t, outcome.OK)
		require.Contains(t, outcome.Detail, "201")
	})

	t.Run("a stream is tested to its end", func(t *testing.T) {
		outcome := p.prober.Probe(context.Background(), p.runner, core.Test{
			Method: "GET", Path: "/stream", ExpectStatus: 200, ExpectStream: &core.StreamCheck{MinEvents: 3, LastContains: "2"}, TimeoutMs: 5000,
		})
		require.True(t, outcome.OK, outcome.Detail)
	})

	require.Zero(t, p.registry.Runners()[0].CapacityUsed, "a finished test holds no slot")
}

func TestAProbeLooksToTheRunnerLikeACustomersRequest(t *testing.T) {
	p := newProbeEdge(t, core.ModeSingleShot)

	status, body := p.request(t, "POST", "/apps/"+p.runnerID+"/app/v1/echo?x=1", http.Header{
		probeHeader: {testPoolSecret}, "Authorization": {"Bearer the-test's-own"}, "Livepeer-Payment": {"stray"}, "Livepeer-Segment": {"stray"},
	}, `{"a":1}`)

	require.Equal(t, http.StatusOK, status, body)
	var got seenByApp
	require.NoError(t, json.Unmarshal([]byte(body), &got))
	require.Equal(t, "/v1/echo", got.Path)
	require.Equal(t, "x=1", got.Query)
	require.Equal(t, `{"a":1}`, got.Body)
	require.Equal(t, "Bearer the-test's-own", got.Headers.Get("Authorization"))
	// What livepeer/node tells a runner about a session, in the shapes it uses.
	require.Equal(t, p.runnerID, got.Headers.Get("Livepeer-Runner-Route"))
	require.Regexp(t, `^session_[a-z2-7]{16}$`, got.Headers.Get("Livepeer-Session-Id"))
	require.Regexp(t, `^[a-z2-7]{52}$`, got.Headers.Get("Livepeer-Session-Token"))
	require.Equal(t, "https://orch.example/runner/"+p.runnerID+"/session/"+got.Headers.Get("Livepeer-Session-Id"), got.Headers.Get("Livepeer-Session-Control"))
	require.Equal(t, "orch.example", got.Headers.Get("X-Forwarded-Host"))
	// And nothing that would give a test away, or the secret with it.
	for _, withheld := range []string{probeHeader, "Livepeer-Payment", "Livepeer-Segment"} {
		require.Empty(t, got.Headers.Values(withheld), "%s must not reach a runner", withheld)
	}
}

func TestAProbeNeedsThePoolSecret(t *testing.T) {
	p := newProbeEdge(t, core.ModeSingleShot)
	for name, header := range map[string]http.Header{
		"no secret":    {},
		"wrong secret": withSecret("not-the-secret"),
		"sent twice":   {probeHeader: {testPoolSecret, testPoolSecret}},
	} {
		status, body := p.request(t, "GET", "/apps/"+p.runnerID+"/app/hello", header, "")
		require.Equal(t, http.StatusUnauthorized, status, name)
		require.Equal(t, "invalid probe authorization\n", body, name)
		status, _ = p.request(t, "POST", "/apps/"+p.runnerID+"/session", header, "")
		require.Equal(t, http.StatusUnauthorized, status, name)
	}

	status, body := p.request(t, "GET", "/apps/runner_unknown/app/hello", withSecret(testPoolSecret), "")
	require.Equal(t, http.StatusNotFound, status)
	require.Equal(t, "runner not found\n", body)

	// An edge that was given no secret accepts no probe at all.
	r, _, _ := newTestRegistry(t)
	admin := httptest.NewServer(r.AdminHandler(nil))
	defer admin.Close()
	resp, err := r.Heartbeat(registration(), "c", "")
	require.NoError(t, err)
	req, _ := http.NewRequest("GET", admin.URL+"/apps/"+resp.RunnerID+"/app/hello", nil)
	req.Header.Set(probeHeader, "")
	res, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	res.Body.Close()
	require.Equal(t, http.StatusUnauthorized, res.StatusCode)
}

func TestAPersistentRunnerIsTestedInsideASession(t *testing.T) {
	p := newProbeEdge(t, core.ModePersistent)

	t.Run("the pool service's prober opens, uses and stops a session", func(t *testing.T) {
		outcome := p.prober.Probe(context.Background(), p.runner, core.Test{Method: "GET", Path: "/hello", ExpectStatus: 200, ExpectContains: []string{`"path":"/hello"`}, TimeoutMs: 5000})
		require.True(t, outcome.OK, outcome.Detail)
		require.Zero(t, p.registry.Runners()[0].CapacityUsed, "the session was stopped")
	})

	t.Run("a session holds a slot until it is stopped", func(t *testing.T) {
		status, body := p.request(t, "POST", "/apps/"+p.runnerID+"/session", withSecret(testPoolSecret), "")
		require.Equal(t, http.StatusOK, status, body)
		var session struct {
			SessionID string `json:"session_id"`
		}
		require.NoError(t, json.Unmarshal([]byte(body), &session))
		info := p.registry.Runners()[0]
		require.Equal(t, 1, info.CapacityUsed)
		require.Equal(t, []string{session.SessionID}, info.SessionIDs)

		// Requests inside it need no secret, and carry the session's id.
		status, body = p.request(t, "GET", "/apps/"+p.runnerID+"/session/"+session.SessionID+"/app/in-session", nil, "")
		require.Equal(t, http.StatusOK, status, body)
		var got seenByApp
		require.NoError(t, json.Unmarshal([]byte(body), &got))
		require.Equal(t, "/in-session", got.Path)
		require.Equal(t, session.SessionID, got.Headers.Get("Livepeer-Session-Id"))

		// The runner's capacity is 2: a second session fits, a third does not.
		status, second := p.request(t, "POST", "/apps/"+p.runnerID+"/session", withSecret(testPoolSecret), "")
		require.Equal(t, http.StatusOK, status)
		status, body = p.request(t, "POST", "/apps/"+p.runnerID+"/session", withSecret(testPoolSecret), "")
		require.Equal(t, http.StatusServiceUnavailable, status)
		require.Equal(t, "no capacity\n", body)
		status, _ = p.request(t, "GET", "/apps/"+p.runnerID+"/app/hello", withSecret(testPoolSecret), "")
		require.Equal(t, http.StatusServiceUnavailable, status, "a single request needs a slot as well")

		status, _ = p.request(t, "POST", "/apps/"+p.runnerID+"/session/"+session.SessionID+"/stop", nil, "")
		require.Equal(t, http.StatusNoContent, status)
		status, _ = p.request(t, "GET", "/apps/"+p.runnerID+"/session/"+session.SessionID+"/app/after", nil, "")
		require.Equal(t, http.StatusNotFound, status, "a stopped session admits nothing")
		status, _ = p.request(t, "POST", "/apps/"+p.runnerID+"/session/"+session.SessionID+"/stop", nil, "")
		require.Equal(t, http.StatusNotFound, status)
		require.Equal(t, 1, p.registry.Runners()[0].CapacityUsed)
		_ = second
	})
}

func TestAProbeSessionNobodyStopsIsReleased(t *testing.T) {
	r, _, c := newTestRegistry(t)
	resp, err := r.Heartbeat(registration(), "c", "")
	require.NoError(t, err)
	_, err = r.reserveProbe(resp.RunnerID)
	require.NoError(t, err)
	beat := func() {
		req := registration()
		req.RunnerID = resp.RunnerID
		_, err := r.Heartbeat(req, resp.HeartbeatSecret, "")
		require.NoError(t, err)
	}

	// Ten minutes of heartbeats, with the pool service gone.
	for range 60 {
		c.advance(10 * time.Second)
		beat()
		r.Expire()
	}
	require.Equal(t, 1, r.Runners()[0].CapacityUsed, "a session lasts its ten minutes")
	c.advance(time.Second)
	r.Expire()
	require.Zero(t, r.Runners()[0].CapacityUsed, "and is then released, so a dead pool service holds no capacity")
}

func TestARunnerWhoseTunnelIsDownFailsItsTest(t *testing.T) {
	r, _, _ := newTestRegistry(t)
	admin := httptest.NewServer(r.AdminHandler(nil))
	defer admin.Close()
	// newTestRegistry gives the registry no pool secret; this one needs it.
	r.poolSecret = testPoolSecret
	resp, err := r.Heartbeat(registration(), "c", "")
	require.NoError(t, err)
	prober, err := orchestrator.NewProber(admin.URL, testPoolSecret, false)
	require.NoError(t, err)

	outcome := prober.Probe(context.Background(), core.OrchRunner{RunnerID: resp.RunnerID, Mode: core.ModeSingleShot}, core.Test{Method: "GET", Path: "/hello", ExpectStatus: 200, TimeoutMs: 2000})

	require.False(t, outcome.OK)
	require.Contains(t, outcome.Detail, "502")
	require.Zero(t, r.Runners()[0].CapacityUsed)
}
