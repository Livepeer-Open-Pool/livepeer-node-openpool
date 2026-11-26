package edge

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"

	"github.com/gorilla/websocket"

	"github.com/Livepeer-Open-Pool/pool/internal/tunnelconn"
)

const maxHeartbeatBody = 1 << 20

// Headers a runner must never be sent. The probe secret would teach members
// the secret; the payment headers would mark, by their absence, a request
// that is a test.
var withheldFromRunners = []string{"Livepeer-Probe-Secret", "Livepeer-Payment", "Livepeer-Segment"}

// PublicHandler serves what members' machines call, on the routes the
// tunnel command has always used:
//
//	POST /runners/heartbeat
//	POST /runners/{runner_id}/unregister
//	GET  /runners/{runner_id}/tunnel
//
// A refusal is its text as a plain-text body, with its status.
func (r *Registry) PublicHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /runners/heartbeat", r.serveHeartbeat)
	mux.HandleFunc("POST /runners/{runner_id}/unregister", r.serveUnregister)
	mux.HandleFunc("GET /runners/{runner_id}/tunnel", r.serveTunnel)
	// For whatever watches the container. It says the edge is up, not that
	// the node or the pool service is.
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok\n")) })
	return mux
}

func (r *Registry) serveHeartbeat(w http.ResponseWriter, req *http.Request) {
	var body HeartbeatRequest
	decoder := json.NewDecoder(http.MaxBytesReader(w, req.Body, maxHeartbeatBody))
	if err := decoder.Decode(&body); err != nil {
		http.Error(w, "invalid heartbeat", http.StatusBadRequest)
		return
	}
	resp, err := r.Heartbeat(body, req.Header.Get("Authorization"), remoteHost(req))
	if err != nil {
		answer(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

func (r *Registry) serveUnregister(w http.ResponseWriter, req *http.Request) {
	if err := r.Unregister(req.PathValue("runner_id"), req.Header.Get("Authorization")); err != nil {
		answer(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (r *Registry) serveTunnel(w http.ResponseWriter, req *http.Request) {
	runnerID, auth := req.PathValue("runner_id"), req.Header.Get("Authorization")
	// Before the upgrade, so that a refusal is an ordinary status the runner
	// can read: 401 and 404 tell it to register again.
	if err := r.AuthorizeTunnel(runnerID, auth); err != nil {
		answer(w, err)
		return
	}
	upgrader := websocket.Upgrader{
		// A runner is not a browser: there is no origin to check, and the
		// heartbeat secret is what authorizes it.
		CheckOrigin:  func(*http.Request) bool { return true },
		Subprotocols: []string{tunnelconn.Protocol},
	}
	ws, err := upgrader.Upgrade(w, req, nil)
	if err != nil {
		return // Upgrade has answered.
	}
	conn := tunnelconn.NewConn(ws)
	t, err := r.AttachTunnel(runnerID, auth, conn)
	if err != nil {
		_ = conn.Close()
		return
	}
	<-t.Done()
}

// RunnerHandler serves the address the edge registers each runner at with
// livepeer/node: /r/{runner_id}/… is sent down that runner's tunnel as /….
// It belongs on a listener only the node can reach: whoever can call it
// reaches members' apps without paying.
func (r *Registry) RunnerHandler() http.Handler {
	proxy := &httputil.ReverseProxy{
		Transport: r.tunnelTransport(),
		Rewrite: func(pr *httputil.ProxyRequest) {
			runnerID := pr.In.PathValue("runner_id")
			pr.Out.URL = &url.URL{
				Scheme:   "http",
				Host:     runnerID,
				Path:     "/" + pr.In.PathValue("path"),
				RawQuery: pr.In.URL.RawQuery,
			}
			pr.Out.Host = pr.In.Host
			// What the node said about where the request came from is kept;
			// Rewrite removed it from the outgoing copy.
			for _, name := range []string{"X-Forwarded-For", "X-Forwarded-Host", "X-Forwarded-Proto"} {
				if values := pr.In.Header.Values(name); len(values) > 0 {
					pr.Out.Header[name] = values
				}
			}
			for _, name := range withheldFromRunners {
				pr.Out.Header.Del(name)
			}
		},
		ErrorHandler: r.proxyError,
	}
	serve := func(w http.ResponseWriter, req *http.Request) {
		runnerID := req.PathValue("runner_id")
		if !r.known(runnerID) {
			http.Error(w, "runner not found", http.StatusNotFound)
			return
		}
		// The node names the session each request belongs to, which is what
		// the edge measures sessions by.
		sessionID := req.Header.Get("Livepeer-Session-Id")
		r.requestBegins(runnerID, sessionID, req.Header.Get("Livepeer-Payer-Address"))
		defer r.requestEnds(runnerID, sessionID)
		proxy.ServeHTTP(w, req)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/r/{runner_id}", serve)
	mux.HandleFunc("/r/{runner_id}/{path...}", serve)
	return mux
}

// tunnelTransport sends a request down the tunnel of the runner its URL
// names as its host. No name is resolved and no network is dialed.
func (r *Registry) tunnelTransport() http.RoundTripper {
	return &http.Transport{
		DialContext: func(ctx context.Context, _, addr string) (net.Conn, error) {
			runnerID, _, err := net.SplitHostPort(addr)
			if err != nil {
				runnerID = addr
			}
			return r.dial(ctx, runnerID)
		},
		// One exchange per stream; there is nothing to pool.
		DisableKeepAlives: true,
	}
}

func (r *Registry) proxyError(w http.ResponseWriter, req *http.Request, err error) {
	var refusal *Error
	if errors.As(err, &refusal) {
		http.Error(w, refusal.Message, refusal.Status)
		return
	}
	if errors.Is(err, context.Canceled) {
		return // the caller went away
	}
	r.log.Warn("request to runner failed", "runner_id", req.PathValue("runner_id"), "err", err)
	http.Error(w, "runner unavailable", http.StatusBadGateway)
}

type probeKey struct{}

func withProbe(ctx context.Context, session *probeSession) context.Context {
	return context.WithValue(ctx, probeKey{}, session)
}

// answer writes a refusal: its text as the body, with its status.
func answer(w http.ResponseWriter, err error) {
	var refusal *Error
	if errors.As(err, &refusal) {
		http.Error(w, refusal.Message, refusal.Status)
		return
	}
	http.Error(w, "internal error", http.StatusInternalServerError)
}

// remoteHost is the address the request came from, without its port.
func remoteHost(req *http.Request) string {
	host, _, err := net.SplitHostPort(strings.TrimSpace(req.RemoteAddr))
	if err != nil {
		return req.RemoteAddr
	}
	return host
}
