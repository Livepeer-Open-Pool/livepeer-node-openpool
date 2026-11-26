// Package edge is Open Pool's front door beside an unmodified livepeer/node.
//
// Members' machines connect to it: each runs livepeer_runner_tunnel, which
// registers here with the machine's credential and opens the tunnel requests
// arrive on. The edge asks the pool service whether the runner may join, and
// keeps what it answered for as long as the runner lives. It stores nothing
// on disk: when a runner registers again, the pool service is asked again.
//
// What it offers the pool service is specified in docs/live-runner-pool.md,
// which was written for the go-livepeer fork's orchestrator. The edge answers
// as that orchestrator does. See docs/architecture.md for the whole picture.
package edge

import (
	"crypto/hmac"
	"crypto/rand"
	"encoding/base32"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

// A runner's state says whether customers are given it. It is separate from
// the status the runner reports, which says whether it can take work.
const (
	// StateProbation runners are registered and can be tested, and are not
	// offered to customers.
	StateProbation = "probation"
	// StateActive runners take customer work.
	StateActive = "active"
	// StateSuspended runners keep their registration and finish the sessions
	// they have, and take no new work.
	StateSuspended = "suspended"
)

// The two ways an app is used.
const (
	ModePersistent = "persistent"
	ModeSingleShot = "single-shot"
)

const (
	defaultHeartbeatInterval = 5 * time.Second
	defaultHeartbeatTTL      = 20 * time.Second
	runnerIDRandomBytes      = 5
	maxMetadataBytes         = 1024
	maxMemberIDBytes         = 128
	// maxCapacity is livepeer/node's limit on an app's capacity.
	maxCapacity = 10000
)

var runnerIDEncoding = base32.StdEncoding.WithPadding(base32.NoPadding)

// Error is a refusal with the HTTP status it is answered with. The message
// is the response body, as plain text.
type Error struct {
	Status  int
	Message string
}

func (e *Error) Error() string { return e.Message }

func refuse(status int, format string, args ...any) *Error {
	return &Error{Status: status, Message: fmt.Sprintf(format, args...)}
}

// GPU is what a runner says about the GPU it runs on.
type GPU struct {
	ID     string `json:"id,omitempty"`
	Name   string `json:"name,omitempty"`
	VRAMMB int    `json:"vram_mb,omitempty"`
}

// Price is an app's price: an amount in USD, per hour or per request.
type Price struct {
	Price    json.Number `json:"price"`
	Currency string      `json:"currency,omitempty"`
	Unit     string      `json:"unit,omitempty"`
}

// HeartbeatRequest is what a runner posts to register and to stay registered.
type HeartbeatRequest struct {
	RunnerID string `json:"runner_id,omitempty"`
	Label    string `json:"label,omitempty"`
	Proxy    bool   `json:"proxy,omitempty"`
	// RunnerURL is accepted only so that it can be refused: a pool runner is
	// reached through its tunnel and never at an address it names.
	RunnerURL string `json:"runner_url,omitempty"`
	Version   string `json:"version,omitempty"`
	Metadata  string `json:"metadata,omitempty"`
	Status    string `json:"status,omitempty"`
	Mode      string `json:"mode,omitempty"`
	GPU       *GPU   `json:"gpu,omitempty"`
	App       string `json:"app"`
	Capacity  int    `json:"capacity"`
	// PriceInfo is whatever the runner sent. It is not read: the operator
	// sets an app's price.
	PriceInfo  json.RawMessage `json:"price_info,omitempty"`
	SessionIDs []string        `json:"session_ids,omitempty"`
	Tunnel     bool            `json:"tunnel,omitempty"`
}

// HeartbeatResponse answers a heartbeat. HeartbeatSecret is set only on a
// registration; the runner presents it from then on.
type HeartbeatResponse struct {
	RunnerID          string   `json:"runner_id"`
	Orchestrator      string   `json:"orchestrator,omitempty"`
	HeartbeatInterval string   `json:"heartbeat_interval"`
	HeartbeatTTL      string   `json:"heartbeat_ttl"`
	HeartbeatSecret   string   `json:"heartbeat_secret,omitempty"`
	SessionIDs        []string `json:"session_ids"`
	// PriceInfo is the price the operator set for the runner's app.
	PriceInfo *Price `json:"price_info,omitempty"`
}

// RunnerInfo is one registered runner as the pool service is told about it.
type RunnerInfo struct {
	RunnerID           string   `json:"runner_id"`
	MemberID           string   `json:"member_id"`
	PayoutAddress      string   `json:"payout_address"`
	State              string   `json:"state"`
	Status             string   `json:"status"`
	Ready              bool     `json:"ready"`
	App                string   `json:"app"`
	Mode               string   `json:"mode"`
	Version            string   `json:"version"`
	Capacity           int      `json:"capacity"`
	CapacityRegistered int      `json:"capacity_registered"`
	CapacityUsed       int      `json:"capacity_used"`
	PriceInfo          Price    `json:"price_info"`
	Tunnel             bool     `json:"tunnel"`
	TunnelConnected    bool     `json:"tunnel_connected"`
	RemoteAddr         string   `json:"remote_addr"`
	RegisteredAtMs     int64    `json:"registered_at_ms"`
	LastHeartbeatMs    int64    `json:"last_heartbeat_ms"`
	SessionIDs         []string `json:"session_ids"`
	Static             bool     `json:"static"`
}

// Options configure a Registry. The zero value of every field but Admitter
// has a default.
type Options struct {
	// Admitter decides each registration.
	Admitter Admitter
	// PublicURL is the address runners reach the edge at, returned to them in
	// each heartbeat's answer.
	PublicURL string
	// OrchAddress is the orchestrator's on-chain address, which the pool
	// service is told with each registration.
	OrchAddress string
	// PoolSecret is the secret the pool service presents when it tests a
	// runner. Without it no probe is accepted.
	PoolSecret string
	// Events is where registrations, state changes and sessions are
	// reported. Nil reports nothing.
	Events            *Emitter
	HeartbeatInterval time.Duration
	HeartbeatTTL      time.Duration
	Logger            *slog.Logger
	// Now is the clock, for tests.
	Now func() time.Time
}

// Registry holds the runners connected to this edge.
type Registry struct {
	admitter    Admitter
	publicURL   string
	orchAddress string
	poolSecret  string
	events      *Emitter
	interval    time.Duration
	ttl         time.Duration
	log         *slog.Logger
	now         func() time.Time
	mu          sync.Mutex
	runners     map[string]*runner
	prices      map[string]Price
	// nodeURL is the node's address as it gives it to runners.
	nodeURL string
	// changed is signalled when what the node should be told may have
	// changed: a runner came or went, changed state or status, or gained or
	// lost its tunnel.
	changed chan struct{}
}

// runner is one registered runner. Everything in it is guarded by the
// registry's lock.
type runner struct {
	id              string
	heartbeatSecret string

	// What the pool service said when the runner registered. It never changes.
	memberID      string
	payoutAddress string
	state         string

	// What the runner registered as. Frozen, but for status, session ids and
	// a capacity up to the registered one.
	label              string
	proxy              bool
	version            string
	metadata           string
	mode               string
	gpu                *GPU
	app                string
	capacity           int
	registeredCapacity int
	status             string

	// nodeSessions are the sessions livepeer/node holds on this runner, as its
	// last answer listed them. The node's account is the one that counts: what
	// a runner says about its own sessions is not kept.
	nodeSessions []string
	// probes are the unpaid sessions the pool service has open on this runner.
	probes map[string]*probeSession
	// sessions are customers' sessions, as the edge measures them, and
	// weiPrice what the node last advertised the runner at.
	sessions map[string]*session
	weiPrice *weiPrice

	price         Price
	remoteAddr    string
	registeredAt  time.Time
	lastHeartbeat time.Time
	tunnel        *tunnel
}

// NewRegistry returns an empty registry.
func NewRegistry(opts Options) (*Registry, error) {
	if opts.Admitter == nil {
		return nil, fmt.Errorf("an admitter is required: every registration is decided by the pool service")
	}
	if opts.HeartbeatInterval <= 0 {
		opts.HeartbeatInterval = defaultHeartbeatInterval
	}
	if opts.HeartbeatTTL <= 0 {
		opts.HeartbeatTTL = defaultHeartbeatTTL
	}
	if opts.HeartbeatTTL <= opts.HeartbeatInterval {
		return nil, fmt.Errorf("the heartbeat TTL (%s) must be longer than the heartbeat interval (%s)", opts.HeartbeatTTL, opts.HeartbeatInterval)
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	return &Registry{
		admitter:    opts.Admitter,
		publicURL:   strings.TrimRight(strings.TrimSpace(opts.PublicURL), "/"),
		orchAddress: strings.TrimSpace(opts.OrchAddress),
		poolSecret:  opts.PoolSecret,
		events:      opts.Events,
		interval:    opts.HeartbeatInterval,
		ttl:         opts.HeartbeatTTL,
		log:         opts.Logger,
		now:         opts.Now,
		runners:     make(map[string]*runner),
		prices:      make(map[string]Price),
		changed:     make(chan struct{}, 1),
	}, nil
}

// Heartbeat registers a runner or keeps one registered. auth is the request's
// Authorization value: the machine's credential on a registration, the
// runner's heartbeat secret afterwards. A refusal is an *Error.
//
// A heartbeat without a runner id is a registration, and the registry picks
// the id. A heartbeat with an id is never one: an id the registry does not
// hold is answered 404 and the pool service is not asked.
func (r *Registry) Heartbeat(req HeartbeatRequest, auth, remoteAddr string) (*HeartbeatResponse, error) {
	req.RunnerID = strings.TrimSpace(req.RunnerID)
	if req.RunnerID == "" {
		return r.register(req, auth, remoteAddr)
	}
	req, err := normalize(req)
	if err != nil {
		return nil, refuse(http.StatusBadRequest, "%s", err)
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	run := r.runners[req.RunnerID]
	now := r.now()
	if run == nil || r.expiredLocked(run, now) {
		return nil, refuse(http.StatusNotFound, "runner not found")
	}
	if !validSecret(auth, run.heartbeatSecret) {
		return nil, refuse(http.StatusUnauthorized, "invalid heartbeat authorization")
	}
	if !req.Tunnel {
		return nil, refuse(http.StatusBadRequest, "tunnel cannot change after registration")
	}
	if err := run.frozen(req); err != nil {
		return nil, err
	}
	if run.status != req.Status || run.capacity != req.Capacity {
		r.notifyLocked()
	}
	run.status = req.Status
	run.capacity = req.Capacity
	run.lastHeartbeat = now
	return r.responseLocked(run, ""), nil
}

// register runs the checks on a registration, in the order the contract
// gives them.
func (r *Registry) register(req HeartbeatRequest, credential, remoteAddr string) (*HeartbeatResponse, error) {
	if strings.TrimSpace(credential) == "" {
		return nil, refuse(http.StatusUnauthorized, "registration requires a credential")
	}
	req, err := normalize(req)
	if err != nil {
		return nil, refuse(http.StatusBadRequest, "%s", err)
	}
	if !req.Tunnel {
		// An address the member names would let a member aim requests at
		// anything the edge can reach.
		return nil, refuse(http.StatusBadRequest, "pool runners must register with a tunnel")
	}
	req.RunnerID = r.newRunnerID()

	// Without the lock: the admitter makes a network call.
	member, err := r.admit(req, credential, remoteAddr)
	if err != nil {
		return nil, err
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	// Counted under the same lock the runner is added under, so two
	// registrations at once count each other.
	count := 0
	for _, other := range r.runners {
		if other.memberID == member.id {
			count++
		}
	}
	if count >= member.maxRunners {
		return nil, refuse(http.StatusTooManyRequests, "member runner limit")
	}
	// After admission, so the pool service sees the attempt.
	price, offered := r.prices[req.App]
	if !offered {
		return nil, refuse(http.StatusBadRequest, "app not offered")
	}
	for r.runners[req.RunnerID] != nil {
		req.RunnerID = newRunnerID()
	}
	now := r.now()
	run := &runner{
		id:                 req.RunnerID,
		heartbeatSecret:    newSecret(),
		memberID:           member.id,
		payoutAddress:      member.payoutAddress,
		state:              member.state,
		label:              req.Label,
		proxy:              req.Proxy,
		version:            req.Version,
		metadata:           req.Metadata,
		mode:               req.Mode,
		gpu:                cloneGPU(req.GPU),
		app:                req.App,
		capacity:           req.Capacity,
		registeredCapacity: req.Capacity,
		status:             req.Status,
		price:              price,
		remoteAddr:         remoteAddr,
		registeredAt:       now,
		lastHeartbeat:      now,
	}
	r.runners[run.id] = run
	r.notifyLocked()
	r.events.emit(EventRegistered, now, run.id, run.memberID, run.app, map[string]any{
		"payout_address": run.payoutAddress, "state": run.state, "mode": run.mode, "capacity": run.capacity, "version": run.version,
		"remote_addr": run.remoteAddr, "price_info": run.price, "tunnel": true, "static": false,
	})
	r.log.Info("runner registered", "runner_id", run.id, "app", run.app, "member_id", run.memberID, "state", run.state, "remote_addr", remoteAddr)
	return r.responseLocked(run, run.heartbeatSecret), nil
}

func (r *Registry) responseLocked(run *runner, secret string) *HeartbeatResponse {
	price := run.price
	return &HeartbeatResponse{
		RunnerID:          run.id,
		Orchestrator:      r.publicURL,
		HeartbeatInterval: r.interval.String(),
		HeartbeatTTL:      r.ttl.String(),
		HeartbeatSecret:   secret,
		// The node's account of the runner's sessions, not the runner's own.
		SessionIDs: append([]string{}, run.nodeSessions...),
		PriceInfo:  &price,
	}
}

// frozen refuses a heartbeat that would change what the runner was admitted
// as. Only its status, its session ids, and a capacity up to the one it
// registered with may change.
func (run *runner) frozen(req HeartbeatRequest) error {
	changed := ""
	switch {
	case req.App != run.app:
		changed = "app"
	case req.Mode != run.mode:
		changed = "mode"
	case req.Version != run.version:
		changed = "version"
	case req.Label != run.label:
		changed = "label"
	case req.Proxy != run.proxy:
		changed = "proxy"
	case req.Metadata != run.metadata:
		changed = "metadata"
	case !sameGPU(req.GPU, run.gpu):
		changed = "gpu"
	}
	if changed != "" {
		return refuse(http.StatusBadRequest, "%s cannot change after registration", changed)
	}
	if req.Capacity > run.registeredCapacity {
		return refuse(http.StatusBadRequest, "capacity cannot exceed the registered capacity")
	}
	return nil
}

// Unregister removes a runner at its own request.
func (r *Registry) Unregister(runnerID, auth string) error {
	r.mu.Lock()
	run := r.runners[runnerID]
	if run == nil || r.expiredLocked(run, r.now()) {
		r.mu.Unlock()
		return refuse(http.StatusNotFound, "runner not found")
	}
	if !validSecret(auth, run.heartbeatSecret) {
		r.mu.Unlock()
		return refuse(http.StatusUnauthorized, "invalid authorization")
	}
	t := r.removeLocked(run, "unregistered", "")
	r.mu.Unlock()
	t.closeWithReason("removed")
	return nil
}

// removeLocked takes the runner out of the registry and returns its tunnel,
// which the caller closes once it has let go of the lock. Its sessions end
// with it. evictReason is why, when the pool service evicted it.
func (r *Registry) removeLocked(run *runner, reason, evictReason string) *tunnel {
	now := r.now()
	r.closeSessionsLocked(run, "runner_removed", now)
	delete(r.runners, run.id)
	t := run.tunnel
	run.tunnel = nil
	r.notifyLocked()
	fields := map[string]any{"reason": reason}
	if evictReason != "" {
		fields["evict_reason"] = evictReason
	}
	r.events.emit(EventRemoved, now, run.id, run.memberID, run.app, fields)
	r.log.Info("runner removed", "runner_id", run.id, "app", run.app, "member_id", run.memberID, "reason", reason)
	return t
}

func (r *Registry) expiredLocked(run *runner, now time.Time) bool {
	return now.Sub(run.lastHeartbeat) > r.ttl
}

// Expire removes every runner whose last heartbeat is older than the TTL and
// returns how many it removed.
func (r *Registry) Expire() int {
	r.mu.Lock()
	now := r.now()
	var tunnels []*tunnel
	removed := 0
	for _, run := range r.runners {
		if r.expiredLocked(run, now) {
			tunnels = append(tunnels, r.removeLocked(run, "expired", ""))
			removed++
		}
	}
	r.expireProbesLocked(now)
	r.mu.Unlock()
	for _, t := range tunnels {
		t.closeWithReason("removed")
	}
	return removed
}

// Run removes expired runners until stop is closed.
func (r *Registry) Run(stop <-chan struct{}) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			r.Expire()
		}
	}
}

// Close ends every tunnel. Runners stay registered until they expire.
func (r *Registry) Close() {
	r.mu.Lock()
	var tunnels []*tunnel
	for _, run := range r.runners {
		tunnels = append(tunnels, run.tunnel)
		run.tunnel = nil
	}
	r.mu.Unlock()
	for _, t := range tunnels {
		t.closeWithReason("removed")
	}
}

// SetPrices replaces the whole price table. An app is offered when it has a
// price: a runner may register only an app that is in the table. On an
// invalid price nothing changes.
func (r *Registry) SetPrices(prices map[string]Price) error {
	table := make(map[string]Price, len(prices))
	for app, price := range prices {
		if app == "" || app != strings.TrimSpace(app) {
			return fmt.Errorf("app %q: the name must not be empty or padded with spaces", app)
		}
		normal, err := normalizePrice(price)
		if err != nil {
			return fmt.Errorf("app %q: %w", app, err)
		}
		table[app] = normal
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	// The pool service sends the table every few seconds, so that an edge
	// that restarted has it back at once. The same table again is nothing new.
	if r.prices != nil && maps.Equal(r.prices, table) {
		return nil
	}
	r.prices = table
	// A registered runner of an app still in the table takes the new price
	// at once. One whose app left the table keeps the price it has.
	for _, run := range r.runners {
		if price, ok := table[run.app]; ok {
			run.price = price
		}
	}
	r.log.Info("prices set", "apps", len(table))
	r.notifyLocked()
	return nil
}

// SetState moves a runner between probation, active and suspended. Leaving
// active does not end the sessions the runner has: the node stops giving it
// new ones and lets those finish.
func (r *Registry) SetState(runnerID, state, reason string) error {
	if !ValidState(state) {
		return refuse(http.StatusBadRequest, "state must be probation, active or suspended")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	run := r.runners[runnerID]
	if run == nil || r.expiredLocked(run, r.now()) {
		return refuse(http.StatusNotFound, "runner not found")
	}
	if run.state == state {
		return nil
	}
	r.log.Info("runner state changed", "runner_id", run.id, "app", run.app, "member_id", run.memberID, "from", run.state, "to", state, "reason", reason)
	r.events.emit(EventStateChanged, r.now(), run.id, run.memberID, run.app, map[string]any{"from": run.state, "to": state, "reason": reason})
	run.state = state
	r.notifyLocked()
	return nil
}

// Changed is signalled when what the node should be told may have changed.
// Signals are merged: one wake-up may stand for several changes.
func (r *Registry) Changed() <-chan struct{} { return r.changed }

func (r *Registry) notifyLocked() {
	select {
	case r.changed <- struct{}{}:
	default: // one is already waiting to be read
	}
}

// Runners lists every registered runner in every state, by id.
func (r *Registry) Runners() []RunnerInfo {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]RunnerInfo, 0, len(r.runners))
	for _, run := range r.runners {
		sessions := append([]string{}, run.nodeSessions...)
		for id := range run.probes {
			sessions = append(sessions, id)
		}
		sort.Strings(sessions)
		out = append(out, RunnerInfo{
			RunnerID:           run.id,
			MemberID:           run.memberID,
			PayoutAddress:      run.payoutAddress,
			State:              run.state,
			Status:             run.status,
			Ready:              run.ready(),
			App:                run.app,
			Mode:               run.mode,
			Version:            run.version,
			Capacity:           run.capacity,
			CapacityRegistered: run.registeredCapacity,
			CapacityUsed:       len(sessions),
			PriceInfo:          run.price,
			Tunnel:             true,
			TunnelConnected:    run.tunnel != nil,
			RemoteAddr:         run.remoteAddr,
			RegisteredAtMs:     run.registeredAt.UnixMilli(),
			LastHeartbeatMs:    run.lastHeartbeat.UnixMilli(),
			SessionIDs:         sessions,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].RunnerID < out[j].RunnerID })
	return out
}

// ready is the one rule for "this runner can take work now": it says so, and
// its tunnel is connected.
func (run *runner) ready() bool {
	return (run.status == "" || run.status == "ready") && run.tunnel != nil
}

// normalize validates a heartbeat and fills in what it left out.
func normalize(req HeartbeatRequest) (HeartbeatRequest, error) {
	if req.Tunnel && strings.TrimSpace(req.RunnerURL) != "" {
		return req, fmt.Errorf("runner_url and tunnel are exclusive")
	}
	if req.App == "" || req.App != strings.TrimSpace(req.App) {
		return req, fmt.Errorf("app must be trimmed")
	}
	if len(req.Metadata) > maxMetadataBytes {
		return req, fmt.Errorf("metadata must be at most %d bytes", maxMetadataBytes)
	}
	if !utf8.ValidString(req.Metadata) || strings.ContainsRune(req.Metadata, utf8.RuneError) {
		return req, fmt.Errorf("metadata must be valid UTF-8")
	}
	if req.Status != strings.ToLower(strings.TrimSpace(req.Status)) {
		return req, fmt.Errorf("status must be lowercase and trimmed")
	}
	switch req.Mode {
	case "":
		req.Mode = ModePersistent
	case "single_shot":
		req.Mode = ModeSingleShot
	case ModePersistent, ModeSingleShot:
	default:
		return req, fmt.Errorf("mode must be %q or %q", ModePersistent, ModeSingleShot)
	}
	if req.Capacity < 0 {
		return req, fmt.Errorf("capacity must be >= 0")
	}
	if req.Capacity == 0 {
		req.Capacity = 1
	}
	// One entry livepeer/node refuses gets the whole heartbeat refused, and
	// with it every member's runner. So nothing it would refuse is let in.
	if req.Capacity > maxCapacity {
		return req, fmt.Errorf("capacity must be at most %d", maxCapacity)
	}
	if req.GPU != nil && req.GPU.VRAMMB < 0 {
		return req, fmt.Errorf("gpu.vram_mb must be >= 0")
	}
	if req.Proxy {
		return req, fmt.Errorf("proxy is not supported for pool runners")
	}
	req.GPU = cloneGPU(req.GPU)
	return req, nil
}

// normalizePrice validates a price as livepeer/node will take it: a positive
// amount in USD, per hour or per request.
func normalizePrice(p Price) (Price, error) {
	amount := strings.TrimSpace(p.Price.String())
	value, ok := parsePositiveDecimal(amount)
	if !ok {
		return Price{}, fmt.Errorf("price must be a positive decimal number")
	}
	currency := strings.ToLower(strings.TrimSpace(p.Currency))
	if currency == "" {
		currency = "usd"
	}
	if currency != "usd" {
		return Price{}, fmt.Errorf("currency must be usd")
	}
	unit := strings.ToLower(strings.TrimSpace(p.Unit))
	if unit == "" {
		unit = "hour"
	}
	if unit != "hour" && unit != "fixed" {
		return Price{}, fmt.Errorf("unit must be hour or fixed")
	}
	return Price{Price: json.Number(value), Currency: currency, Unit: unit}, nil
}

// parsePositiveDecimal accepts digits with at most one point, such as 0.03,
// and nothing that means zero.
func parsePositiveDecimal(s string) (string, bool) {
	if s == "" || len(s) > 40 {
		return "", false
	}
	points, nonzero := 0, false
	for i, c := range s {
		switch {
		case c == '.':
			points++
			if points > 1 || i == 0 || i == len(s)-1 {
				return "", false
			}
		case c >= '0' && c <= '9':
			if c != '0' {
				nonzero = true
			}
		default:
			return "", false
		}
	}
	return s, nonzero
}

func (r *Registry) newRunnerID() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	for {
		id := newRunnerID()
		if r.runners[id] == nil {
			return id
		}
	}
}

func newRunnerID() string {
	return "runner_" + strings.ToLower(runnerIDEncoding.EncodeToString(randomBytes(runnerIDRandomBytes)))
}

func newSecret() string {
	return hex.EncodeToString(randomBytes(32))
}

func randomBytes(n int) []byte {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		panic(fmt.Sprintf("no random bytes: %v", err))
	}
	return b
}

func validSecret(got, want string) bool {
	return want != "" && hmac.Equal([]byte(got), []byte(want))
}

func cloneGPU(gpu *GPU) *GPU {
	if gpu == nil {
		return nil
	}
	c := *gpu
	return &c
}

func sameGPU(a, b *GPU) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}
