package edge

import (
	"crypto/subtle"
	"encoding/base32"
	"encoding/json"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"time"
)

// A probe is how the pool service tests a runner: a request, or a session,
// on one named runner in any state, that nobody pays for. The routes and the
// header are the fork orchestrator's (docs/live-runner-pool.md, change 3), so
// the pool service's prober needs only another address:
//
//	POST /apps/{runner_id}/session                         with the probe secret
//	*    /apps/{runner_id}/session/{session_id}/app/…      inside that session
//	POST /apps/{runner_id}/session/{session_id}/stop
//	*    /apps/{runner_id}/app/…                           with the probe secret
//
// The fork ran a probe through the orchestrator. livepeer/node has no unpaid
// path to a runner it does not advertise, so the edge sends a probe down the
// tunnel itself, dressed as the node dresses a customer's request: the same
// session headers, and none of the headers a runner must not see.
//
// The runner must not be able to tell a test from work, or it could behave
// only when tested. For an app that is a plain HTTP server it cannot. An app
// that calls back to the orchestrator during a session would find the node
// does not know a probe's session.

const (
	probeHeader = "Livepeer-Probe-Secret"
	// probeSessionTTL bounds a probe session, so that a pool service that
	// dies in the middle of a test does not hold a runner's capacity for good.
	probeSessionTTL = 10 * time.Minute
)

var sessionEncoding = base32.StdEncoding.WithPadding(base32.NoPadding)

// probeSession is one unpaid session on one runner.
type probeSession struct {
	id       string
	runnerID string
	token    string
	started  time.Time
}

// registerProbeRoutes adds the probe routes to the pool service's listener.
func (r *Registry) registerProbeRoutes(mux *http.ServeMux) {
	proxy := &httputil.ReverseProxy{
		Transport: r.tunnelTransport(),
		Rewrite: func(pr *httputil.ProxyRequest) {
			session, _ := pr.In.Context().Value(probeKey{}).(*probeSession)
			pr.Out.URL = &url.URL{
				Scheme:   "http",
				Host:     session.runnerID,
				Path:     "/" + pr.In.PathValue("path"),
				RawQuery: pr.In.URL.RawQuery,
			}
			// What the node tells a runner about a session.
			pr.Out.Header.Set("Livepeer-Runner-Route", session.runnerID)
			pr.Out.Header.Set("Livepeer-Session-Id", session.id)
			pr.Out.Header.Set("Livepeer-Session-Token", session.token)
			pr.Out.Header.Set("Livepeer-Session-Control", r.controlURL(session))
			// And where it says the request came from: through its own public
			// address, never the pool service's.
			if public, err := url.Parse(r.nodePublicURL()); err == nil && public.Host != "" {
				pr.Out.Header.Set("X-Forwarded-Host", public.Host)
				pr.Out.Header.Set("X-Forwarded-Proto", "http")
			}
			for _, name := range withheldFromRunners {
				pr.Out.Header.Del(name)
			}
		},
		ErrorHandler: r.proxyError,
	}
	forward := func(w http.ResponseWriter, req *http.Request, session *probeSession) {
		proxy.ServeHTTP(w, req.WithContext(withProbe(req.Context(), session)))
	}

	mux.HandleFunc("POST /apps/{runner_id}/session", func(w http.ResponseWriter, req *http.Request) {
		if !r.probeAuthorized(w, req) {
			return
		}
		session, err := r.reserveProbe(req.PathValue("runner_id"))
		if err != nil {
			answer(w, err)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{"session_id": session.id, "control_url": r.controlURL(session)})
	})
	mux.HandleFunc("POST /apps/{runner_id}/session/{session_id}/stop", func(w http.ResponseWriter, req *http.Request) {
		if !r.releaseProbe(req.PathValue("runner_id"), req.PathValue("session_id"), "stopped") {
			http.Error(w, "session not found", http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	// Inside a session the requests are ordinary: the session's id, which
	// only the pool service was given, is what admits them.
	inSession := func(w http.ResponseWriter, req *http.Request) {
		session := r.probe(req.PathValue("runner_id"), req.PathValue("session_id"))
		if session == nil {
			http.Error(w, "session not found", http.StatusNotFound)
			return
		}
		forward(w, req, session)
	}
	mux.HandleFunc("/apps/{runner_id}/session/{session_id}/app", inSession)
	mux.HandleFunc("/apps/{runner_id}/session/{session_id}/app/{path...}", inSession)
	// A single request is a session that lasts as long as its answer.
	once := func(w http.ResponseWriter, req *http.Request) {
		if !r.probeAuthorized(w, req) {
			return
		}
		session, err := r.reserveProbe(req.PathValue("runner_id"))
		if err != nil {
			answer(w, err)
			return
		}
		defer r.releaseProbe(session.runnerID, session.id, "completed")
		forward(w, req, session)
	}
	mux.HandleFunc("/apps/{runner_id}/app", once)
	mux.HandleFunc("/apps/{runner_id}/app/{path...}", once)
}

// probeAuthorized checks the probe secret and answers 401 without it. Every
// request that opens a probe carries it exactly once.
func (r *Registry) probeAuthorized(w http.ResponseWriter, req *http.Request) bool {
	values := req.Header.Values(probeHeader)
	if r.poolSecret == "" || len(values) != 1 || subtle.ConstantTimeCompare([]byte(values[0]), []byte(r.poolSecret)) != 1 {
		http.Error(w, "invalid probe authorization", http.StatusUnauthorized)
		return false
	}
	return true
}

// reserveProbe opens an unpaid session on the runner, whatever its state. It
// takes one of the runner's slots, as a customer's session does.
func (r *Registry) reserveProbe(runnerID string) (*probeSession, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	run := r.runners[runnerID]
	now := r.now()
	if run == nil || r.expiredLocked(run, now) {
		return nil, refuse(http.StatusNotFound, "runner not found")
	}
	if len(run.nodeSessions)+len(run.probes) >= run.capacity {
		return nil, refuse(http.StatusServiceUnavailable, "no capacity")
	}
	session := &probeSession{
		// The shapes livepeer/node gives a session's id and token.
		id:       "session_" + strings.ToLower(sessionEncoding.EncodeToString(randomBytes(10))),
		token:    strings.ToLower(sessionEncoding.EncodeToString(randomBytes(32))),
		runnerID: runnerID,
		started:  now,
	}
	if run.probes == nil {
		run.probes = make(map[string]*probeSession)
	}
	run.probes[session.id] = session
	// Reported as any session is, and as unpaid: the pool's own tests are not
	// work done for customers.
	r.events.emit(EventSessionReserved, now, run.id, run.memberID, run.app, map[string]any{"session_id": session.id, "sender": "", "paid": false, "via": "runner"})
	return session, nil
}

// probe returns the runner's open probe session with that id, or nil.
func (r *Registry) probe(runnerID, sessionID string) *probeSession {
	r.mu.Lock()
	defer r.mu.Unlock()
	run := r.runners[runnerID]
	if run == nil {
		return nil
	}
	return run.probes[sessionID]
}

// releaseProbe ends a probe session and reports whether there was one.
func (r *Registry) releaseProbe(runnerID, sessionID, reason string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	run := r.runners[runnerID]
	if run == nil || run.probes[sessionID] == nil {
		return false
	}
	session := run.probes[sessionID]
	delete(run.probes, sessionID)
	r.emitProbeReleasedLocked(run, session, reason, r.now())
	return true
}

func (r *Registry) emitProbeReleasedLocked(run *runner, session *probeSession, reason string, now time.Time) {
	r.events.emit(EventSessionReleased, now, run.id, run.memberID, run.app, map[string]any{
		"session_id": session.id, "sender": "", "paid": false, "duration_ms": now.Sub(session.started).Milliseconds(),
		"reason": reason, "units_total": "0", "fee_wei_total": "0",
	})
}

// expireProbesLocked ends the probe sessions nobody stopped.
func (r *Registry) expireProbesLocked(now time.Time) {
	for _, run := range r.runners {
		for id, session := range run.probes {
			if now.Sub(session.started) > probeSessionTTL {
				delete(run.probes, id)
				r.emitProbeReleasedLocked(run, session, "expired", now)
				r.log.Warn("probe session expired: nobody stopped it", "runner_id", run.id, "session_id", id)
			}
		}
	}
}

// controlURL is the address the node gives a runner for a session's
// callbacks. For a probe the node does not know the session, so a call to it
// fails; see the note at the top of this file.
func (r *Registry) controlURL(session *probeSession) string {
	return r.nodePublicURL() + "/runner/" + url.PathEscape(session.runnerID) + "/session/" + url.PathEscape(session.id)
}

// nodePublicURL is the node's address as it gives it to runners: what it said
// in its last answer to a heartbeat, or until then the edge's own public
// address, which in a region is the same host.
func (r *Registry) nodePublicURL() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.nodeURL != "" {
		return r.nodeURL
	}
	return r.publicURL
}

func (r *Registry) setNodePublicURL(raw string) {
	raw = strings.TrimRight(strings.TrimSpace(raw), "/")
	if raw == "" {
		return
	}
	r.mu.Lock()
	r.nodeURL = raw
	r.mu.Unlock()
}
