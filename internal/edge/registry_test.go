package edge

import (
	"errors"
	"io"
	"log/slog"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// stubAdmitter answers every registration the way answer says, and keeps what
// it was asked.
type stubAdmitter struct {
	mu     sync.Mutex
	asked  []AdmissionRequest
	answer func(AdmissionRequest) (*AdmissionResponse, error)
}

func (a *stubAdmitter) Admit(req AdmissionRequest) (*AdmissionResponse, error) {
	a.mu.Lock()
	a.asked = append(a.asked, req)
	answer := a.answer
	a.mu.Unlock()
	if answer == nil {
		return &AdmissionResponse{Allow: true, MemberID: "mbr_1", PayoutAddress: "0x00000000000000000000000000000000000000aa"}, nil
	}
	return answer(req)
}

func (a *stubAdmitter) calls() []AdmissionRequest {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]AdmissionRequest(nil), a.asked...)
}

// clock is a time the test moves by hand.
type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *clock) advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// newTestRegistry is a registry that offers the app "echo" and admits every
// registration as member mbr_1 unless the admitter is told otherwise.
func newTestRegistry(t *testing.T) (*Registry, *stubAdmitter, *clock) {
	t.Helper()
	admitter := &stubAdmitter{}
	c := &clock{t: time.Unix(1_790_000_000, 0)}
	r, err := NewRegistry(Options{Admitter: admitter, PublicURL: "https://edge.example", OrchAddress: "0x1234", Logger: quiet(), Now: c.now})
	require.NoError(t, err)
	require.NoError(t, r.SetPrices(map[string]Price{"echo": {Price: "0.50", Unit: "hour"}}))
	t.Cleanup(r.Close)
	return r, admitter, c
}

func registration() HeartbeatRequest {
	return HeartbeatRequest{App: "echo", Mode: ModeSingleShot, Version: "1.0.0", Status: "ready", Capacity: 2, Tunnel: true}
}

func requireRefused(t *testing.T, err error, status int, message string) {
	t.Helper()
	var refusal *Error
	require.ErrorAs(t, err, &refusal)
	require.Equal(t, status, refusal.Status, refusal.Message)
	require.Equal(t, message, refusal.Message)
}

func TestARegistrationIsDecidedByThePoolService(t *testing.T) {
	r, admitter, _ := newTestRegistry(t)

	resp, err := r.Heartbeat(registration(), "credential-1", "203.0.113.7")
	require.NoError(t, err)

	require.Regexp(t, `^runner_[a-z2-7]{8}$`, resp.RunnerID)
	require.NotEmpty(t, resp.HeartbeatSecret)
	require.Equal(t, "https://edge.example", resp.Orchestrator)
	require.Equal(t, "5s", resp.HeartbeatInterval)
	require.Equal(t, "20s", resp.HeartbeatTTL)
	require.NotNil(t, resp.SessionIDs, "session_ids is an array even when empty")
	require.Equal(t, &Price{Price: "0.50", Currency: "usd", Unit: "hour"}, resp.PriceInfo)

	asked := admitter.calls()
	require.Len(t, asked, 1)
	require.Equal(t, AdmissionRequest{
		Event:       "register",
		OrchAddress: "0x1234",
		RemoteAddr:  "203.0.113.7",
		Credential:  "credential-1",
		Runner:      AdmissionRunner{RunnerID: resp.RunnerID, Tunnel: true, Version: "1.0.0", Status: "ready", Mode: ModeSingleShot, App: "echo", Capacity: 2},
	}, asked[0])

	runners := r.Runners()
	require.Len(t, runners, 1)
	got := runners[0]
	require.Equal(t, resp.RunnerID, got.RunnerID)
	require.Equal(t, "mbr_1", got.MemberID)
	require.Equal(t, "0x00000000000000000000000000000000000000aa", got.PayoutAddress)
	require.Equal(t, StateProbation, got.State, "a runner starts on probation unless the pool service says otherwise")
	require.Equal(t, "ready", got.Status)
	require.False(t, got.Ready, "a runner without a tunnel cannot take work")
	require.True(t, got.Tunnel)
	require.False(t, got.TunnelConnected)
	require.Equal(t, 2, got.Capacity)
	require.Equal(t, 2, got.CapacityRegistered)
	require.Equal(t, "203.0.113.7", got.RemoteAddr)
}

func TestLaterHeartbeatsDoNotAskThePoolService(t *testing.T) {
	r, admitter, c := newTestRegistry(t)
	first, err := r.Heartbeat(registration(), "credential-1", "")
	require.NoError(t, err)

	c.advance(5 * time.Second)
	next := registration()
	next.RunnerID = first.RunnerID
	next.Status = "unavailable"
	resp, err := r.Heartbeat(next, first.HeartbeatSecret, "")
	require.NoError(t, err)

	require.Equal(t, first.RunnerID, resp.RunnerID)
	require.Empty(t, resp.HeartbeatSecret, "the secret is given once")
	require.Len(t, admitter.calls(), 1)
	require.Equal(t, "unavailable", r.Runners()[0].Status)
	require.Equal(t, c.now().UnixMilli(), r.Runners()[0].LastHeartbeatMs)
}

func TestRegistrationsRefusedBeforeThePoolServiceIsAsked(t *testing.T) {
	cases := []struct {
		name    string
		change  func(*HeartbeatRequest)
		auth    string
		status  int
		message string
	}{
		{"no credential", func(*HeartbeatRequest) {}, "  ", http.StatusUnauthorized, "registration requires a credential"},
		{"no tunnel", func(h *HeartbeatRequest) { h.Tunnel = false; h.RunnerURL = "http://10.0.0.1:8000" }, "c", http.StatusBadRequest, "pool runners must register with a tunnel"},
		{"a tunnel and an address", func(h *HeartbeatRequest) { h.RunnerURL = "http://10.0.0.1:8000" }, "c", http.StatusBadRequest, "runner_url and tunnel are exclusive"},
		{"no app", func(h *HeartbeatRequest) { h.App = "" }, "c", http.StatusBadRequest, "app must be trimmed"},
		{"an unknown mode", func(h *HeartbeatRequest) { h.Mode = "batch" }, "c", http.StatusBadRequest, `mode must be "persistent" or "single-shot"`},
		{"a negative capacity", func(h *HeartbeatRequest) { h.Capacity = -1 }, "c", http.StatusBadRequest, "capacity must be >= 0"},
		{"more capacity than the node takes", func(h *HeartbeatRequest) { h.Capacity = 10001 }, "c", http.StatusBadRequest, "capacity must be at most 10000"},
		{"negative GPU memory", func(h *HeartbeatRequest) { h.GPU = &GPU{VRAMMB: -1} }, "c", http.StatusBadRequest, "gpu.vram_mb must be >= 0"},
		{"a proxy", func(h *HeartbeatRequest) { h.Proxy = true }, "c", http.StatusBadRequest, "proxy is not supported for pool runners"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r, admitter, _ := newTestRegistry(t)
			req := registration()
			tc.change(&req)
			_, err := r.Heartbeat(req, tc.auth, "")
			requireRefused(t, err, tc.status, tc.message)
			require.Empty(t, admitter.calls())
			require.Empty(t, r.Runners())
		})
	}
}

func TestAHeartbeatNamingAnUnknownRunnerIsNotARegistration(t *testing.T) {
	r, admitter, _ := newTestRegistry(t)
	req := registration()
	req.RunnerID = "runner_chosen"

	_, err := r.Heartbeat(req, "credential-1", "")

	requireRefused(t, err, http.StatusNotFound, "runner not found")
	require.Empty(t, admitter.calls())
	require.Empty(t, r.Runners(), "an id a runner supplies is never adopted")
}

func TestAdmissionFailsClosed(t *testing.T) {
	cases := []struct {
		name    string
		answer  func(AdmissionRequest) (*AdmissionResponse, error)
		status  int
		message string
	}{
		{"denied with a reason", func(AdmissionRequest) (*AdmissionResponse, error) {
			return &AdmissionResponse{Allow: false, Reason: "unknown credential"}, nil
		}, http.StatusForbidden, "unknown credential"},
		{"denied without one", func(AdmissionRequest) (*AdmissionResponse, error) {
			return &AdmissionResponse{}, nil
		}, http.StatusForbidden, "registration denied"},
		{"no decision", func(AdmissionRequest) (*AdmissionResponse, error) {
			return nil, errors.New("timeout")
		}, http.StatusServiceUnavailable, "admission unavailable"},
		{"allowed with no member", func(AdmissionRequest) (*AdmissionResponse, error) {
			return &AdmissionResponse{Allow: true}, nil
		}, http.StatusServiceUnavailable, "admission unavailable"},
		{"allowed into a state there is not", func(AdmissionRequest) (*AdmissionResponse, error) {
			return &AdmissionResponse{Allow: true, MemberID: "m", State: "trusted"}, nil
		}, http.StatusServiceUnavailable, "admission unavailable"},
		{"allowed with a payout address that is not one", func(AdmissionRequest) (*AdmissionResponse, error) {
			return &AdmissionResponse{Allow: true, MemberID: "m", PayoutAddress: "alice"}, nil
		}, http.StatusServiceUnavailable, "admission unavailable"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r, admitter, _ := newTestRegistry(t)
			admitter.answer = tc.answer
			_, err := r.Heartbeat(registration(), "credential-1", "")
			requireRefused(t, err, tc.status, tc.message)
			require.Len(t, admitter.calls(), 1)
			require.Empty(t, r.Runners())
		})
	}
}

func TestThePoolServiceChoosesTheStartingState(t *testing.T) {
	r, admitter, _ := newTestRegistry(t)
	admitter.answer = func(AdmissionRequest) (*AdmissionResponse, error) {
		return &AdmissionResponse{Allow: true, MemberID: "m", State: StateActive}, nil
	}
	_, err := r.Heartbeat(registration(), "c", "")
	require.NoError(t, err)
	require.Equal(t, StateActive, r.Runners()[0].State)
}

func TestAnAppWithoutAPriceIsNotOffered(t *testing.T) {
	r, admitter, _ := newTestRegistry(t)
	req := registration()
	req.App = "not-in-the-catalog"

	_, err := r.Heartbeat(req, "credential-1", "")

	requireRefused(t, err, http.StatusBadRequest, "app not offered")
	require.Len(t, admitter.calls(), 1, "the pool service sees the attempt")
	require.Empty(t, r.Runners())
}

func TestAMemberCannotExceedItsRunnerLimit(t *testing.T) {
	r, admitter, c := newTestRegistry(t)
	admitter.answer = func(AdmissionRequest) (*AdmissionResponse, error) {
		return &AdmissionResponse{Allow: true, MemberID: "m1", MaxRunners: 2}, nil
	}
	_, err := r.Heartbeat(registration(), "c", "")
	require.NoError(t, err)
	second, err := r.Heartbeat(registration(), "c", "")
	require.NoError(t, err)

	_, err = r.Heartbeat(registration(), "c", "")
	requireRefused(t, err, http.StatusTooManyRequests, "member runner limit")

	// Another member is not counted against this one.
	admitter.answer = func(AdmissionRequest) (*AdmissionResponse, error) {
		return &AdmissionResponse{Allow: true, MemberID: "m2"}, nil
	}
	_, err = r.Heartbeat(registration(), "c", "")
	require.NoError(t, err)

	// Once one of m1's runners has gone, the next registers.
	require.NoError(t, r.Unregister(second.RunnerID, second.HeartbeatSecret))
	c.advance(time.Second)
	admitter.answer = func(AdmissionRequest) (*AdmissionResponse, error) {
		return &AdmissionResponse{Allow: true, MemberID: "m1", MaxRunners: 2}, nil
	}
	_, err = r.Heartbeat(registration(), "c", "")
	require.NoError(t, err)
}

func TestTwoRegistrationsAtOnceCountEachOther(t *testing.T) {
	r, admitter, _ := newTestRegistry(t)
	release := make(chan struct{})
	admitter.answer = func(AdmissionRequest) (*AdmissionResponse, error) {
		<-release // both are admitted before either is added
		return &AdmissionResponse{Allow: true, MemberID: "m1", MaxRunners: 1}, nil
	}
	errs := make(chan error, 2)
	for range 2 {
		go func() {
			_, err := r.Heartbeat(registration(), "c", "")
			errs <- err
		}()
	}
	require.Eventually(t, func() bool { return len(admitter.calls()) == 2 }, time.Second, time.Millisecond)
	close(release)

	first, second := <-errs, <-errs
	if first != nil {
		first, second = second, first
	}
	require.NoError(t, first)
	requireRefused(t, second, http.StatusTooManyRequests, "member runner limit")
	require.Len(t, r.Runners(), 1)
}

func TestWhatARunnerWasAdmittedAsIsFrozen(t *testing.T) {
	r, _, _ := newTestRegistry(t)
	first, err := r.Heartbeat(registration(), "c", "")
	require.NoError(t, err)
	beat := func(change func(*HeartbeatRequest)) error {
		req := registration()
		req.RunnerID = first.RunnerID
		change(&req)
		_, err := r.Heartbeat(req, first.HeartbeatSecret, "")
		return err
	}

	frozen := map[string]func(*HeartbeatRequest){
		"app":      func(h *HeartbeatRequest) { h.App = "other" },
		"mode":     func(h *HeartbeatRequest) { h.Mode = ModePersistent },
		"version":  func(h *HeartbeatRequest) { h.Version = "2.0.0" },
		"label":    func(h *HeartbeatRequest) { h.Label = "mine" },
		"metadata": func(h *HeartbeatRequest) { h.Metadata = "{}" },
		"gpu":      func(h *HeartbeatRequest) { h.GPU = &GPU{Name: "H100"} },
	}
	for field, change := range frozen {
		requireRefused(t, beat(change), http.StatusBadRequest, field+" cannot change after registration")
	}
	requireRefused(t, beat(func(h *HeartbeatRequest) { h.Tunnel = false }), http.StatusBadRequest, "tunnel cannot change after registration")
	requireRefused(t, beat(func(h *HeartbeatRequest) { h.Capacity = 3 }), http.StatusBadRequest, "capacity cannot exceed the registered capacity")
	require.Equal(t, "1.0.0", r.Runners()[0].Version, "a refused heartbeat changes nothing")

	// Capacity may drop and come back; status and session ids may change.
	require.NoError(t, beat(func(h *HeartbeatRequest) { h.Capacity = 1 }))
	require.Equal(t, 1, r.Runners()[0].Capacity)
	require.Equal(t, 2, r.Runners()[0].CapacityRegistered)
	require.NoError(t, beat(func(h *HeartbeatRequest) { h.Capacity = 2; h.Status = "unavailable"; h.SessionIDs = []string{"s1"} }))
	require.Equal(t, 2, r.Runners()[0].Capacity)
	require.Equal(t, "unavailable", r.Runners()[0].Status)
	require.Empty(t, r.Runners()[0].SessionIDs, "a runner's own account of its sessions is not the one that counts")
}

func TestOnlyTheHeartbeatSecretKeepsARunnerRegistered(t *testing.T) {
	r, _, _ := newTestRegistry(t)
	first, err := r.Heartbeat(registration(), "credential-1", "")
	require.NoError(t, err)
	req := registration()
	req.RunnerID = first.RunnerID

	for _, auth := range []string{"", "credential-1", first.HeartbeatSecret + "x"} {
		_, err = r.Heartbeat(req, auth, "")
		requireRefused(t, err, http.StatusUnauthorized, "invalid heartbeat authorization")
	}
}

func TestARunnerThatStopsHeartbeatingExpires(t *testing.T) {
	r, _, c := newTestRegistry(t)
	first, err := r.Heartbeat(registration(), "c", "")
	require.NoError(t, err)

	c.advance(20 * time.Second)
	require.Zero(t, r.Expire(), "a runner lasts its whole TTL")
	c.advance(time.Second)

	// Expired, it is already gone to anyone who asks, before the sweep.
	req := registration()
	req.RunnerID = first.RunnerID
	_, err = r.Heartbeat(req, first.HeartbeatSecret, "")
	requireRefused(t, err, http.StatusNotFound, "runner not found")
	requireRefused(t, r.AuthorizeTunnel(first.RunnerID, first.HeartbeatSecret), http.StatusNotFound, "runner not found")
	requireRefused(t, r.Unregister(first.RunnerID, first.HeartbeatSecret), http.StatusNotFound, "runner not found")

	require.Equal(t, 1, r.Expire())
	require.Empty(t, r.Runners())
}

func TestUnregisteringNeedsTheHeartbeatSecret(t *testing.T) {
	r, _, _ := newTestRegistry(t)
	first, err := r.Heartbeat(registration(), "credential-1", "")
	require.NoError(t, err)

	requireRefused(t, r.Unregister(first.RunnerID, "credential-1"), http.StatusUnauthorized, "invalid authorization")
	requireRefused(t, r.Unregister("runner_other", first.HeartbeatSecret), http.StatusNotFound, "runner not found")
	require.Len(t, r.Runners(), 1)

	require.NoError(t, r.Unregister(first.RunnerID, first.HeartbeatSecret))
	require.Empty(t, r.Runners())
	req := registration()
	req.RunnerID = first.RunnerID
	_, err = r.Heartbeat(req, first.HeartbeatSecret, "")
	requireRefused(t, err, http.StatusNotFound, "runner not found")
}

func TestThePriceTable(t *testing.T) {
	r, admitter, _ := newTestRegistry(t)
	admitter.answer = func(AdmissionRequest) (*AdmissionResponse, error) {
		return &AdmissionResponse{Allow: true, MemberID: "m1", MaxRunners: 5}, nil
	}
	first, err := r.Heartbeat(registration(), "c", "")
	require.NoError(t, err)

	t.Run("an invalid table changes nothing", func(t *testing.T) {
		bad := map[string]Price{
			"zero":       {Price: "0"},
			"negative":   {Price: "-1"},
			"not a sum":  {Price: "cheap"},
			"euros":      {Price: "1", Currency: "eur"},
			"per 720p":   {Price: "1", Unit: "720p"}, // livepeer/node refuses it
			"per minute": {Price: "1", Unit: "minute"},
		}
		for name, price := range bad {
			require.Error(t, r.SetPrices(map[string]Price{"echo": {Price: "9"}, name: price}), name)
		}
		require.Error(t, r.SetPrices(map[string]Price{" padded": {Price: "1"}}))
		require.Equal(t, Price{Price: "0.50", Currency: "usd", Unit: "hour"}, r.Runners()[0].PriceInfo)
	})

	t.Run("a new price reaches registered runners at once", func(t *testing.T) {
		require.NoError(t, r.SetPrices(map[string]Price{"echo": {Price: "0.75", Currency: "USD", Unit: "Fixed"}}))
		require.Equal(t, Price{Price: "0.75", Currency: "usd", Unit: "fixed"}, r.Runners()[0].PriceInfo)
	})

	t.Run("the same table again is nothing new for the node", func(t *testing.T) {
		changed := func() bool {
			select {
			case <-r.Changed():
				return true
			default:
				return false
			}
		}
		changed() // whatever came before
		// The pool service sends its table every few seconds.
		require.NoError(t, r.SetPrices(map[string]Price{"echo": {Price: "0.75", Currency: "usd", Unit: "fixed"}}))
		require.NoError(t, r.SetPrices(map[string]Price{"echo": {Price: "0.75", Unit: "FIXED"}}))
		require.False(t, changed(), "an unchanged table must not send the node a heartbeat")
		require.NoError(t, r.SetPrices(map[string]Price{"echo": {Price: "0.80", Unit: "fixed"}}))
		require.True(t, changed())
		require.NoError(t, r.SetPrices(map[string]Price{"echo": {Price: "0.75", Unit: "fixed"}}))
		require.True(t, changed())
	})

	t.Run("an app that leaves the table keeps its runners and takes no new ones", func(t *testing.T) {
		require.NoError(t, r.SetPrices(map[string]Price{"other": {Price: "1"}}))
		require.Equal(t, Price{Price: "0.75", Currency: "usd", Unit: "fixed"}, r.Runners()[0].PriceInfo)
		req := registration()
		req.RunnerID = first.RunnerID
		_, err := r.Heartbeat(req, first.HeartbeatSecret, "")
		require.NoError(t, err)
		_, err = r.Heartbeat(registration(), "c2", "")
		requireRefused(t, err, http.StatusBadRequest, "app not offered")
	})
}

func TestARegistryNeedsAnAdmitter(t *testing.T) {
	_, err := NewRegistry(Options{})
	require.ErrorContains(t, err, "admitter")
	_, err = NewRegistry(Options{Admitter: &stubAdmitter{}, HeartbeatInterval: time.Minute, HeartbeatTTL: time.Second})
	require.ErrorContains(t, err, "TTL")
}
