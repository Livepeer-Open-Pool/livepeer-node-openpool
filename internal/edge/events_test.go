package edge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/require"
)

// published keeps what an emitter publishes, in order.
type published struct {
	mu     sync.Mutex
	events []map[string]any
	keys   []string
	fail   error
}

func (p *published) Publish(_ context.Context, key string, value []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.fail != nil {
		return p.fail
	}
	var event map[string]any
	if err := json.Unmarshal(value, &event); err != nil {
		return err
	}
	p.events = append(p.events, event)
	p.keys = append(p.keys, key)
	return nil
}

func (p *published) all() []map[string]any {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]map[string]any(nil), p.events...)
}

// ofType returns the published events of one type, once at least n are there.
func (p *published) ofType(t *testing.T, eventType string, n int) []map[string]any {
	t.Helper()
	var found []map[string]any
	require.Eventually(t, func() bool {
		found = nil
		for _, event := range p.all() {
			if event["event_type"] == eventType {
				found = append(found, event)
			}
		}
		return len(found) >= n
	}, 5*time.Second, 5*time.Millisecond, "%d %s events", n, eventType)
	return found
}

// newEventRegistry is a test registry whose events are published to memory.
// round is the round events are stamped with; zero is a region with no chain.
func newEventRegistry(t *testing.T, round int64) (*Registry, *stubAdmitter, *clock, *published) {
	t.Helper()
	sink := &published{}
	var source RoundSource
	if round > 0 {
		source = func(context.Context) (int64, error) { return round, nil }
	}
	emitter := NewEmitter(sink, "0xorch", source, quiet())
	admitter := &stubAdmitter{}
	c := &clock{t: time.Unix(1_790_000_000, 0)}
	r, err := NewRegistry(Options{Admitter: admitter, PublicURL: "https://edge.example", PoolSecret: testPoolSecret, Events: emitter, Logger: quiet(), Now: c.now})
	require.NoError(t, err)
	require.NoError(t, r.SetPrices(map[string]Price{"echo": {Price: "0.50", Unit: "hour"}}))
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		emitter.Run(ctx)
	}()
	t.Cleanup(func() {
		r.Close()
		stop()
		<-done
	})
	return r, admitter, c, sink
}

func TestEveryEventCarriesTheEnvelopeTheLedgerReads(t *testing.T) {
	r, admitter, _, sink := newEventRegistry(t, 4412)
	id := admitAs(t, r, admitter, StateProbation, nil)
	require.NoError(t, r.SetState(id, StateActive, "passed its test"))
	require.NoError(t, r.Evict(id, "banned"))

	registered := sink.ofType(t, EventRegistered, 1)[0]
	require.Regexp(t, `^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`, registered["event_id"])
	require.Equal(t, "0xorch", registered["orch_address"])
	require.Equal(t, float64(1_790_000_000_000), registered["ts_ms"])
	require.Equal(t, float64(4412), registered["round"], "windows are counted in rounds")
	require.Equal(t, id, registered["runner_id"])
	require.Equal(t, "m1", registered["member_id"])
	require.Equal(t, "echo", registered["app"])
	require.Equal(t, StateProbation, registered["state"])
	require.Equal(t, "single-shot", registered["mode"])
	require.Equal(t, float64(2), registered["capacity"])
	require.Equal(t, true, registered["tunnel"])
	require.Equal(t, map[string]any{"price": 0.5, "currency": "usd", "unit": "hour"}, registered["price_info"], "the operator's price, as a number, as the fork wrote it")

	changed := sink.ofType(t, EventStateChanged, 1)[0]
	require.Equal(t, StateProbation, changed["from"])
	require.Equal(t, StateActive, changed["to"])
	require.Equal(t, "passed its test", changed["reason"])

	removed := sink.ofType(t, EventRemoved, 1)[0]
	require.Equal(t, "evicted", removed["reason"])
	require.Equal(t, "banned", removed["evict_reason"])

	// One runner's events share a key, so that they stay in order.
	sink.mu.Lock()
	defer sink.mu.Unlock()
	for _, key := range sink.keys {
		require.Equal(t, id, key)
	}
	seen := map[any]bool{}
	for _, event := range sink.events {
		require.False(t, seen[event["event_id"]], "every event has its own id")
		seen[event["event_id"]] = true
	}
}

func TestWhyARunnerLeftIsSaid(t *testing.T) {
	r, admitter, c, sink := newEventRegistry(t, 0)
	admitter.answer = func(AdmissionRequest) (*AdmissionResponse, error) {
		return &AdmissionResponse{Allow: true, MemberID: "m1", MaxRunners: 5}, nil
	}
	left, err := r.Heartbeat(registration(), "c", "")
	require.NoError(t, err)
	require.NoError(t, r.Unregister(left.RunnerID, left.HeartbeatSecret))
	_, err = r.Heartbeat(registration(), "c", "")
	require.NoError(t, err)
	c.advance(time.Minute)
	r.Expire()

	removed := sink.ofType(t, EventRemoved, 2)
	require.Equal(t, "unregistered", removed[0]["reason"])
	require.Equal(t, "expired", removed[1]["reason"])
	require.NotContains(t, removed[0], "round", "a region with no chain has no round to give")
}

// priced registers an active runner the node advertises at the given price.
func priced(t *testing.T, r *Registry, admitter *stubAdmitter, mode, wei, unit string) string {
	t.Helper()
	id := admitAs(t, r, admitter, StateActive, func(h *HeartbeatRequest) { h.Mode = mode })
	amount, ok := new(big.Int).SetString(wei, 10)
	require.True(t, ok)
	r.setWeiPrices(map[string]weiPrice{id: {wei: amount, unit: unit}})
	return id
}

func TestASingleShotSessionIsOneRequestWorthItsLength(t *testing.T) {
	r, admitter, c, sink := newEventRegistry(t, 4412)
	id := priced(t, r, admitter, ModeSingleShot, "4921872723", "seconds") // 0.03 USD an hour, in wei a second

	r.requestBegins(id, "session_a", "0x00000000000000000000000000000000000000bb")
	c.advance(950 * time.Millisecond)
	r.requestEnds(id, "session_a")

	reserved := sink.ofType(t, EventSessionReserved, 1)[0]
	require.Equal(t, "session_a", reserved["session_id"])
	require.Equal(t, "0x00000000000000000000000000000000000000bb", reserved["sender"])
	require.Equal(t, true, reserved["paid"])
	require.Equal(t, "runner", reserved["via"])
	require.Equal(t, map[string]any{"price": "4921872723", "currency": "wei", "unit": "seconds"}, reserved["price_info"])

	released := sink.ofType(t, EventSessionReleased, 1)[0]
	require.Equal(t, "session_a", released["session_id"])
	require.Equal(t, true, released["paid"])
	require.Equal(t, "completed", released["reason"])
	require.Equal(t, float64(950), released["duration_ms"])
	require.Equal(t, "0.950000", released["units_total"])
	// 4921872723 wei a second for 0.95 of a second, rounded down to a wei.
	require.Equal(t, "4675779086", released["fee_wei_total"])
	require.Equal(t, float64(4412), released["round"])
}

func TestASessionShorterThanAMillisecondIsStillWork(t *testing.T) {
	r, admitter, c, sink := newEventRegistry(t, 4412)
	id := priced(t, r, admitter, ModeSingleShot, "4921872723", "seconds")

	r.requestBegins(id, "session_a", "")
	c.advance(250 * time.Microsecond)
	r.requestEnds(id, "session_a")

	released := sink.ofType(t, EventSessionReleased, 1)[0]
	require.Equal(t, float64(0), released["duration_ms"])
	require.Equal(t, "1230468", released["fee_wei_total"], "a quarter of a millisecond at 4921872723 wei a second")
}

func TestAFixedPriceSessionIsWorthItsOnePrice(t *testing.T) {
	r, admitter, c, sink := newEventRegistry(t, 4412)
	id := priced(t, r, admitter, ModeSingleShot, "500000000000", "fixed")

	r.requestBegins(id, "session_a", "")
	c.advance(90 * time.Second)
	r.requestEnds(id, "session_a")

	released := sink.ofType(t, EventSessionReleased, 1)[0]
	require.Equal(t, "1", released["units_total"])
	require.Equal(t, "500000000000", released["fee_wei_total"], "however long it took")
}

func TestASessionKeepsThePriceItBeganAt(t *testing.T) {
	r, admitter, c, sink := newEventRegistry(t, 4412)
	id := priced(t, r, admitter, ModeSingleShot, "1000", "seconds")

	r.requestBegins(id, "session_a", "")
	r.setWeiPrices(map[string]weiPrice{id: {wei: big.NewInt(9000), unit: "seconds"}}) // the exchange rate moved
	c.advance(2 * time.Second)
	r.requestEnds(id, "session_a")
	r.requestBegins(id, "session_b", "")
	c.advance(2 * time.Second)
	r.requestEnds(id, "session_b")

	released := sink.ofType(t, EventSessionReleased, 2)
	require.Equal(t, "2000", released[0]["fee_wei_total"])
	require.Equal(t, "18000", released[1]["fee_wei_total"])
}

func TestWithNoChainASessionIsReportedAndWorthNothing(t *testing.T) {
	r, admitter, c, sink := newEventRegistry(t, 0)
	id := admitAs(t, r, admitter, StateActive, nil)

	r.requestBegins(id, "session_a", "")
	c.advance(time.Second)
	r.requestEnds(id, "session_a")

	released := sink.ofType(t, EventSessionReleased, 1)[0]
	require.Equal(t, false, released["paid"])
	require.Equal(t, "0", released["fee_wei_total"])
	require.Equal(t, float64(1000), released["duration_ms"])
}

func TestAPersistentSessionLastsUntilTheNodeNoLongerListsIt(t *testing.T) {
	r, admitter, c, sink := newEventRegistry(t, 4412)
	id := priced(t, r, admitter, ModePersistent, "1000", "seconds")

	// The node lists a session before any request of it has come by.
	r.setNodeSessions(map[string][]string{id: {"session_a"}})
	sink.ofType(t, EventSessionReserved, 1)
	// Requests come and go inside it without ending it.
	c.advance(10 * time.Second)
	r.requestBegins(id, "session_a", "0x00000000000000000000000000000000000000bb")
	c.advance(5 * time.Second)
	r.requestEnds(id, "session_a")
	r.setNodeSessions(map[string][]string{id: {"session_a"}})
	c.advance(45 * time.Second)
	require.Len(t, sink.ofType(t, EventSessionReserved, 1), 1, "one session, however many requests")

	// The node lists it no more: it has ended.
	r.setNodeSessions(map[string][]string{})

	released := sink.ofType(t, EventSessionReleased, 1)[0]
	require.Equal(t, "stopped", released["reason"])
	require.Equal(t, float64(60_000), released["duration_ms"])
	require.Equal(t, "60000", released["fee_wei_total"])
	require.Equal(t, "0x00000000000000000000000000000000000000bb", released["sender"], "learned from the request that carried it")
}

func TestAPersistentSessionTheNodeNeverListedStillEnds(t *testing.T) {
	r, admitter, c, sink := newEventRegistry(t, 4412)
	id := priced(t, r, admitter, ModePersistent, "1000", "seconds")

	// It began and ended between two of the node's lists.
	r.requestBegins(id, "session_a", "")
	c.advance(3 * time.Second)
	r.requestEnds(id, "session_a")
	c.advance(2 * time.Second)
	r.setNodeSessions(map[string][]string{})
	require.Equal(t, 1, openSessions(r, id), "one list without it is not yet the end: the node may not have caught up")
	c.advance(5 * time.Second)
	r.setNodeSessions(map[string][]string{})

	released := sink.ofType(t, EventSessionReleased, 1)[0]
	require.Equal(t, float64(3000), released["duration_ms"], "measured to its last request, not to when its end was noticed")
	require.Equal(t, "3000", released["fee_wei_total"])
}

func TestARequestInFlightKeepsItsSessionOpen(t *testing.T) {
	r, admitter, c, sink := newEventRegistry(t, 4412)
	id := priced(t, r, admitter, ModePersistent, "1000", "seconds")

	r.requestBegins(id, "session_a", "")
	for range 5 { // a long answer, streamed, while the node's lists go by
		c.advance(5 * time.Second)
		r.setNodeSessions(map[string][]string{})
		require.Equal(t, 1, openSessions(r, id))
	}
	r.requestEnds(id, "session_a")
	r.setNodeSessions(map[string][]string{})
	r.setNodeSessions(map[string][]string{})

	require.Zero(t, openSessions(r, id))
	released := sink.ofType(t, EventSessionReleased, 1)[0]
	require.Equal(t, float64(25_000), released["duration_ms"], "measured to the end of its last answer")
}

func TestARunnersSessionsEndWithIt(t *testing.T) {
	r, admitter, c, sink := newEventRegistry(t, 4412)
	id := priced(t, r, admitter, ModePersistent, "1000", "seconds")
	r.setNodeSessions(map[string][]string{id: {"session_a"}})
	_, err := r.reserveProbe(id)
	require.NoError(t, err)
	c.advance(4 * time.Second)

	require.NoError(t, r.Evict(id, "banned"))

	released := sink.ofType(t, EventSessionReleased, 2)
	for _, event := range released {
		require.Equal(t, "runner_removed", event["reason"])
		require.Equal(t, float64(4000), event["duration_ms"])
	}
	// The session before the runner: the ledger books a session to a runner it knows.
	types := []string{}
	for _, event := range sink.all() {
		types = append(types, event["event_type"].(string))
	}
	require.Equal(t, EventRemoved, types[len(types)-1])
}

func TestAProbeIsReportedAsUnpaid(t *testing.T) {
	r, admitter, c, sink := newEventRegistry(t, 4412)
	id := priced(t, r, admitter, ModeSingleShot, "1000", "seconds")

	session, err := r.reserveProbe(id)
	require.NoError(t, err)
	c.advance(2 * time.Second)
	require.True(t, r.releaseProbe(id, session.id, "stopped"))

	reserved := sink.ofType(t, EventSessionReserved, 1)[0]
	require.Equal(t, false, reserved["paid"])
	require.Equal(t, "", reserved["sender"])
	released := sink.ofType(t, EventSessionReleased, 1)[0]
	require.Equal(t, false, released["paid"], "the pool's own tests are not work done for customers")
	require.Equal(t, "0", released["fee_wei_total"], "whatever the runner's price")
	require.Equal(t, "stopped", released["reason"])
	require.Equal(t, float64(2000), released["duration_ms"])
}

// openSessions is how many customers' sessions the edge holds open on a
// runner. Unlike what has been published, it is known at once.
func openSessions(r *Registry, runnerID string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	if run := r.runners[runnerID]; run != nil {
		return len(run.sessions)
	}
	return 0
}

func onlyType(events []map[string]any, eventType string) []map[string]any {
	var out []map[string]any
	for _, event := range events {
		if event["event_type"] == eventType {
			out = append(out, event)
		}
	}
	return out
}

func TestAnEventThatCannotBePublishedIsLoggedWholeAndCounted(t *testing.T) {
	sink := &published{fail: errors.New("the broker is away")}
	var logged strings.Builder
	emitter := NewEmitter(sink, "0xorch", nil, textLogger(&logged))
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		emitter.Run(ctx)
	}()

	emitter.emit(EventSessionReleased, time.UnixMilli(1000), "runner_a", "m1", "echo", map[string]any{"session_id": "session_a", "fee_wei_total": "12345"})

	require.Eventually(t, func() bool { return emitter.Dropped() == 1 }, 2*time.Second, 5*time.Millisecond)
	stop()
	<-done
	// Everything the ledger needs to book it by hand is in the log.
	for _, part := range []string{"event not published", "the broker is away", "session_a", "12345", "runner_a", "m1"} {
		require.Contains(t, logged.String(), part)
	}
}

func TestRaisingAnEventNeverWaits(t *testing.T) {
	var logged strings.Builder
	emitter := NewEmitter(&published{}, "0xorch", nil, textLogger(&logged)) // nobody is publishing

	started := time.Now()
	for i := range eventQueueSize + 3 {
		emitter.emit(EventStateChanged, time.UnixMilli(1000), fmt.Sprintf("runner_%d", i), "m1", "echo", nil)
	}

	require.Less(t, time.Since(started), 2*time.Second)
	require.Equal(t, int64(3), emitter.Dropped(), "what does not fit is given up on, and said")
	require.Contains(t, logged.String(), "queue of events waiting to be published is full")
}

func TestAnEventWaitsForTheRoundRatherThanGoWithoutOne(t *testing.T) {
	sink := &published{}
	var mu sync.Mutex
	round, fail := int64(0), true
	source := func(context.Context) (int64, error) {
		mu.Lock()
		defer mu.Unlock()
		if fail {
			return 0, errors.New("the node has not seen the chain yet")
		}
		return round, nil
	}
	emitter := NewEmitter(sink, "0xorch", source, quiet())
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	go emitter.Run(ctx)

	emitter.emit(EventSessionReleased, time.UnixMilli(1000), "runner_a", "m1", "echo", nil)
	time.Sleep(100 * time.Millisecond)
	require.Empty(t, sink.all(), "an event with no round could never be paid")

	mu.Lock()
	round, fail = 4412, false
	mu.Unlock()
	require.Equal(t, float64(4412), sink.ofType(t, EventSessionReleased, 1)[0]["round"])

	// Once a round has been read, a later failure uses it: a round is a day long.
	mu.Lock()
	fail = true
	mu.Unlock()
	emitter.mu.Lock()
	emitter.roundAt = time.Now().Add(-time.Hour)
	emitter.mu.Unlock()
	emitter.emit(EventSessionReleased, time.UnixMilli(2000), "runner_a", "m1", "echo", nil)
	require.Equal(t, float64(4412), sink.ofType(t, EventSessionReleased, 2)[1]["round"])
}

func TestTheRegistrarReadsWhatTheNodeAdvertisesEachRunnerAt(t *testing.T) {
	r, admitter, _, _ := newEventRegistry(t, 4412)
	node := newFakeNode(t)
	registrar := newTestRegistrar(t, r, node)
	hourly := admitAs(t, r, admitter, StateActive, nil)
	fixed := admitAs(t, r, admitter, StateActive, nil)
	free := admitAs(t, r, admitter, StateActive, nil)
	node.discovery = fmt.Sprintf(`[{"address":"https://orch.example","runners":[
		{"url":"https://orch.example/apps/%s/app","app":"echo","price_info":{"price":4921872723,"price_usd":"0.0000083","currency":"wei","unit":"seconds"}},
		{"url":"https://orch.example/apps/%s/app","app":"echo","price_info":{"price":500000000000,"currency":"wei","unit":"fixed"}},
		{"url":"https://orch.example/apps/%s/app","app":"echo"},
		{"url":"https://orch.example/apps/someone-elses/app","app":"other","price_info":{"price":1,"currency":"wei","unit":"seconds"}}
	]}]`, hourly, fixed, free)

	registrar.Beat(context.Background())

	prices := map[string]*weiPrice{}
	r.mu.Lock()
	for id, run := range r.runners {
		prices[id] = run.weiPrice
	}
	r.mu.Unlock()
	require.Equal(t, "4921872723", prices[hourly].wei.String())
	require.Equal(t, "seconds", prices[hourly].unit)
	require.Equal(t, "500000000000", prices[fixed].wei.String())
	require.Equal(t, "fixed", prices[fixed].unit)
	require.Nil(t, prices[free], "a runner the node advertises no price for is worth nothing, as off-chain")
}

// A node behind a reverse proxy is told its public address, and from then on
// answers only requests for that host. Asked for its own listener's address
// it says "route not found": the edge would register no runner with it, and
// read no price, booking every session as worth nothing.
func TestBehindAReverseProxyTheNodeIsAskedForByItsPublicHost(t *testing.T) {
	r, admitter, _, _ := newEventRegistry(t, 4412)
	node := newFakeNode(t)
	node.publicHost = "orch.example:8443"
	runner := admitAs(t, r, admitter, StateActive, nil)
	node.discovery = fmt.Sprintf(`[{"address":"https://orch.example:8443","runners":[
		{"url":"https://orch.example:8443/apps/%s/app","app":"echo","price_info":{"price":500000000000,"currency":"wei","unit":"fixed"}}]}]`, runner)
	price := func() *weiPrice {
		r.mu.Lock()
		defer r.mu.Unlock()
		return r.runners[runner].weiPrice
	}

	// Not told the node's public address, the edge gets nowhere with it.
	untold := newTestRegistrar(t, r, node)
	untold.Beat(context.Background())
	require.False(t, untold.Registered())
	require.Nil(t, price())

	told, err := NewRegistrar(r, NodeOptions{URL: node.server.URL, PublicURL: "https://orch.example:8443/", BootstrapSecret: node.bootstrap,
		RunnerBaseURL: "http://edge:8946/", Logger: quiet()})
	require.NoError(t, err)
	told.Beat(context.Background())
	require.True(t, told.Registered())
	require.NotNil(t, price())
	require.Equal(t, "500000000000", price().wei.String())

	_, err = NewRegistrar(r, NodeOptions{URL: node.server.URL, PublicURL: "orch.example", BootstrapSecret: node.bootstrap, RunnerBaseURL: "http://edge:8946/"})
	require.ErrorContains(t, err, "the node's public address")
}

func TestRequestsTheNodeSendsAreMeasuredAsTheyPass(t *testing.T) {
	sink := &published{}
	emitter := NewEmitter(sink, "0xorch", nil, quiet())
	admitter := &stubAdmitter{answer: func(AdmissionRequest) (*AdmissionResponse, error) {
		return &AdmissionResponse{Allow: true, MemberID: "m1", State: StateActive}, nil
	}}
	r, err := NewRegistry(Options{Admitter: admitter, Events: emitter, Logger: quiet(), HeartbeatInterval: 50 * time.Millisecond, HeartbeatTTL: 5 * time.Second})
	require.NoError(t, err)
	require.NoError(t, r.SetPrices(map[string]Price{"echo": {Price: "0.50"}}))
	e := &edgeServers{registry: r, admitter: admitter, public: newServer(t, r.PublicHandler()), runners: newServer(t, r.RunnerHandler())}
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		emitter.Run(ctx)
	}()
	t.Cleanup(func() {
		r.Close()
		stop()
		<-done
	})
	app := newApp(t)
	client, _, _ := startRunner(t, e, app.URL)
	r.setWeiPrices(map[string]weiPrice{client.RunnerID(): {wei: big.NewInt(1_000_000), unit: "seconds"}})

	req, err := http.NewRequest("GET", e.runners.URL+"/r/"+client.RunnerID()+"/stream", nil)
	require.NoError(t, err)
	req.Header.Set("Livepeer-Session-Id", "session_from_the_node")
	req.Header.Set("Livepeer-Payer-Address", "0x00000000000000000000000000000000000000bb")
	res, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	_, _ = io.Copy(io.Discard, res.Body)
	res.Body.Close()

	reserved := sink.ofType(t, EventSessionReserved, 1)[0]
	require.Equal(t, "session_from_the_node", reserved["session_id"])
	require.Equal(t, "0x00000000000000000000000000000000000000bb", reserved["sender"])
	released := sink.ofType(t, EventSessionReleased, 1)[0]
	require.Equal(t, "completed", released["reason"])
	// The app streams three events 20 ms apart: the session lasted the whole answer.
	require.GreaterOrEqual(t, released["duration_ms"], float64(40))
	fee, ok := new(big.Int).SetString(released["fee_wei_total"].(string), 10)
	require.True(t, ok)
	require.Positive(t, fee.Sign())

	// A request with no session id is forwarded and not counted as work.
	res, err = http.Get(e.runners.URL + "/r/" + client.RunnerID() + "/hello")
	require.NoError(t, err)
	res.Body.Close()
	require.Equal(t, http.StatusOK, res.StatusCode)
	require.Len(t, onlyType(sink.all(), EventSessionReserved), 1)
}

// The ledger is the reader these events are written for. This puts the
// edge's own events through it.
func TestTheLedgerBooksTheEdgesEvents(t *testing.T) {
	r, admitter, c, sink := newEventRegistry(t, 4412)
	id := priced(t, r, admitter, ModeSingleShot, "1000", "seconds")
	r.requestBegins(id, "session_a", "0x00000000000000000000000000000000000000bb")
	c.advance(2500 * time.Millisecond)
	r.requestEnds(id, "session_a")
	probe, err := r.reserveProbe(id)
	require.NoError(t, err)
	r.releaseProbe(id, probe.id, "completed")
	sink.ofType(t, EventSessionReleased, 2)

	books := newLedger(t)
	for _, event := range sink.all() {
		raw, err := json.Marshal(event)
		require.NoError(t, err)
		require.NoError(t, books.apply(raw), "%s", raw)
		require.NoError(t, books.apply(raw), "taking an event twice changes nothing")
	}

	fees, sessions := books.earned(t, "m1", "echo", 4412)
	require.Equal(t, "2500", fees, "1000 wei a second for two and a half seconds")
	require.Equal(t, int64(1), sessions, "the probe is not work")
}

func TestKafkaPublisherNeedsBrokersAndATopic(t *testing.T) {
	_, err := NewKafkaPublisher(KafkaOptions{})
	require.Error(t, err)
	_, err = NewKafkaPublisher(KafkaOptions{Brokers: []string{"redpanda:9092"}, Topic: "openpool-eu", User: "edge"})
	require.ErrorContains(t, err, "go together")
	p, err := NewKafkaPublisher(KafkaOptions{Brokers: []string{"redpanda:9092"}, Topic: "openpool-eu"})
	require.NoError(t, err)
	require.NoError(t, p.Close())
}

// Against a real broker, when OPENPOOL_TEST_KAFKA_BROKERS names one. The
// topic must exist; see README.md.
func TestKafkaPublisherAgainstARealBroker(t *testing.T) {
	brokers := os.Getenv("OPENPOOL_TEST_KAFKA_BROKERS")
	if brokers == "" {
		t.Skip("OPENPOOL_TEST_KAFKA_BROKERS is not set")
	}
	topic := os.Getenv("OPENPOOL_TEST_KAFKA_TOPIC")
	publisher, err := NewKafkaPublisher(KafkaOptions{Brokers: splitList(brokers), Topic: topic})
	require.NoError(t, err)
	defer publisher.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	marker := newEventID()
	for i := range 3 {
		require.NoError(t, publisher.Publish(ctx, "runner_a", []byte(fmt.Sprintf(`{"event_id":"%s","n":%d}`, marker, i))))
	}

	reader := kafka.NewReader(kafka.ReaderConfig{Brokers: splitList(brokers), Topic: topic, MinBytes: 1, MaxBytes: 1 << 20, MaxWait: time.Second})
	defer reader.Close()
	var got []string
	for len(got) < 3 {
		msg, err := reader.ReadMessage(ctx)
		require.NoError(t, err)
		if strings.Contains(string(msg.Value), marker) {
			require.Equal(t, "runner_a", string(msg.Key))
			got = append(got, string(msg.Value))
		}
	}
	for i, value := range got {
		require.Contains(t, value, fmt.Sprintf(`"n":%d`, i), "one runner's events arrive in the order they were sent")
	}
}
