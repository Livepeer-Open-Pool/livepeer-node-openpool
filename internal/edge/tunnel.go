package edge

import (
	"context"
	"io"
	"net"
	"net/http"
	"sync"

	"github.com/hashicorp/yamux"

	"github.com/Livepeer-Open-Pool/pool/internal/tunnelconn"
)

// tunnel is one connected tunnel: the yamux session the edge opens a stream
// on for each request it sends the runner. See docs/tunnel.md.
type tunnel struct {
	runnerID string
	session  *yamux.Session
	done     chan struct{}
	doneOnce sync.Once

	mu     sync.Mutex
	reason string
}

// Done is closed when the tunnel's session has ended for any reason.
func (t *tunnel) Done() <-chan struct{} { return t.done }

// Reason says why the tunnel ended: "replaced", "removed", or "closed" (the
// runner hung up or stopped answering); empty while it is connected.
func (t *tunnel) Reason() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.reason
}

// closeWithReason ends the session. It is safe on a nil tunnel, which is a
// runner that had none.
func (t *tunnel) closeWithReason(reason string) {
	if t == nil {
		return
	}
	t.mu.Lock()
	if t.reason == "" {
		t.reason = reason
	}
	t.mu.Unlock()
	_ = t.session.Close()
}

func (t *tunnel) finish() {
	t.mu.Lock()
	if t.reason == "" {
		t.reason = "closed"
	}
	t.mu.Unlock()
	t.doneOnce.Do(func() { close(t.done) })
}

// AuthorizeTunnel says whether a tunnel may be attached to the runner with
// this Authorization value. It runs before the WebSocket upgrade, so that a
// refusal is an ordinary HTTP status: 404 for a runner the registry does not
// hold, 401 for a wrong heartbeat secret.
func (r *Registry) AuthorizeTunnel(runnerID, auth string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	_, err := r.authorizeTunnelLocked(runnerID, auth)
	return err
}

func (r *Registry) authorizeTunnelLocked(runnerID, auth string) (*runner, error) {
	run := r.runners[runnerID]
	if run == nil || r.expiredLocked(run, r.now()) {
		return nil, refuse(http.StatusNotFound, "runner not found")
	}
	if !validSecret(auth, run.heartbeatSecret) {
		return nil, refuse(http.StatusUnauthorized, "invalid tunnel authorization")
	}
	return run, nil
}

// AttachTunnel runs a yamux session over conn and makes it the runner's
// tunnel. A tunnel already attached is closed with reason "replaced". The
// registry closes the session when the runner is removed, and forgets it when
// the session ends by itself.
func (r *Registry) AttachTunnel(runnerID, auth string, conn net.Conn) (*tunnel, error) {
	r.mu.Lock()
	run, err := r.authorizeTunnelLocked(runnerID, auth)
	if err != nil {
		r.mu.Unlock()
		return nil, err
	}
	session, err := yamux.Server(conn, tunnelconn.YamuxConfig(io.Discard))
	if err != nil {
		r.mu.Unlock()
		return nil, refuse(http.StatusInternalServerError, "tunnel session: %v", err)
	}
	t := &tunnel{runnerID: runnerID, session: session, done: make(chan struct{})}
	old := run.tunnel
	run.tunnel = t
	app := run.app
	r.notifyLocked()
	r.mu.Unlock()

	old.closeWithReason("replaced")
	r.log.Info("tunnel connected", "runner_id", runnerID, "app", app, "remote", conn.RemoteAddr())
	go r.watchTunnel(t, app)
	return t, nil
}

func (r *Registry) watchTunnel(t *tunnel, app string) {
	<-t.session.CloseChan()
	r.mu.Lock()
	if run := r.runners[t.runnerID]; run != nil && run.tunnel == t {
		run.tunnel = nil
		r.notifyLocked()
	}
	r.mu.Unlock()
	t.finish()
	r.log.Info("tunnel closed", "runner_id", t.runnerID, "app", app, "reason", t.Reason())
}

// dial opens one stream on the runner's current tunnel. The tunnel is looked
// up at each dial, so a tunnel that reconnected is used without the caller
// noticing; a dial while none is attached fails.
func (r *Registry) dial(_ context.Context, runnerID string) (net.Conn, error) {
	r.mu.Lock()
	run := r.runners[runnerID]
	var t *tunnel
	if run != nil {
		t = run.tunnel
	}
	r.mu.Unlock()
	if run == nil {
		return nil, refuse(http.StatusNotFound, "runner not found")
	}
	if t == nil {
		return nil, refuse(http.StatusBadGateway, "runner tunnel not connected")
	}
	stream, err := t.session.OpenStream()
	if err != nil {
		return nil, refuse(http.StatusBadGateway, "runner tunnel: %v", err)
	}
	return stream, nil
}

// known says whether the registry holds the runner.
func (r *Registry) known(runnerID string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.runners[runnerID] != nil
}
