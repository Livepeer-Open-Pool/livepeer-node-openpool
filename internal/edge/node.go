package edge

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"
)

// To livepeer/node the edge is one runner that registers many apps: one app
// for each of the pool's active runners. The node is unmodified, so this file
// speaks its heartbeat as its documentation and code define it
// (docs/http-api.md in livepeer/node, "Live Runner HTTP").
//
// A runner on probation or suspended is not in the heartbeat. The node treats
// an app that drops out of a heartbeat as draining: it gets no new sessions
// and the ones it has finish. That is what suspended means.

const (
	nodeRequestTimeout = 5 * time.Second
	maxNodeResponse    = 4 << 20
	// maxNodeApps is livepeer/node's limit on the apps one runner registers.
	maxNodeApps = 512
)

// NodeOptions say where the node is and how it reaches runners through the
// edge.
type NodeOptions struct {
	// URL is the node's listener, on the network the edge shares with it.
	URL string
	// PublicURL is the node's ServiceURL: the address customers reach it at,
	// when that is not URL. A node told its public address answers only
	// requests for that host, as a reverse proxy passes them on; one for the
	// address of its own listener gets "route not found". So the edge asks
	// for that host in everything it sends the node, as the proxy does.
	PublicURL string
	// BootstrapSecret is the node's BootstrapSecretFile: what registers a
	// runner with it. It never leaves that network.
	BootstrapSecret string
	// RunnerBaseURL is the edge's RunnerHandler as the node reaches it. A
	// runner is registered at RunnerBaseURL/r/<runner id>.
	RunnerBaseURL string
	// Version is reported to the node as the runner's version.
	Version string
	// Interval overrides the heartbeat interval the node asks for; tests set
	// it. Zero follows the node.
	Interval time.Duration
	Logger   *slog.Logger
}

// Registrar keeps the node told which of the pool's runners are active.
type Registrar struct {
	registry   *Registry
	node       *url.URL
	publicHost string // the Host the node's customers ask for; empty when it is the node's own
	bootstrap  string
	runnerBase string
	version    string
	override   time.Duration
	client     *http.Client
	log        *slog.Logger

	mu         sync.Mutex
	runnerID   string
	credential string
	seq        uint64
	interval   time.Duration
	failing    bool // the last heartbeat failed; so the log says once that it recovered
}

// nodeApp is one app in a heartbeat to the node.
type nodeApp struct {
	ID        string    `json:"id"`
	RunnerURL string    `json:"runner_url"`
	Version   string    `json:"version"`
	Metadata  string    `json:"metadata"`
	GPU       *GPU      `json:"gpu,omitempty"`
	Status    string    `json:"status"`
	Mode      string    `json:"mode"`
	App       string    `json:"app"`
	Capacity  int       `json:"capacity"`
	PriceInfo nodePrice `json:"price_info"`
}

type nodePrice struct {
	Price    json.Number `json:"price"`
	Currency string      `json:"currency"`
	Unit     string      `json:"unit"`
}

type nodeHeartbeat struct {
	RunnerID string    `json:"runner_id,omitempty"`
	Version  string    `json:"version"`
	Seq      *uint64   `json:"seq,omitempty"`
	Apps     []nodeApp `json:"apps"`
}

type nodeAnswer struct {
	RunnerID          string  `json:"runner_id"`
	Orchestrator      string  `json:"orchestrator"`
	HeartbeatInterval string  `json:"heartbeat_interval"`
	HeartbeatSecret   string  `json:"heartbeat_secret"`
	Seq               *uint64 `json:"seq"`
	Apps              []struct {
		ID         string   `json:"id"`
		Status     string   `json:"status"`
		SessionIDs []string `json:"session_ids"`
	} `json:"apps"`
	Error string `json:"error"`
}

// NewRegistrar returns a registrar for the registry's runners.
func NewRegistrar(registry *Registry, opts NodeOptions) (*Registrar, error) {
	node, err := absoluteHTTP(opts.URL)
	if err != nil {
		return nil, fmt.Errorf("the node's address: %w", err)
	}
	runnerBase, err := absoluteHTTP(opts.RunnerBaseURL)
	if err != nil {
		return nil, fmt.Errorf("the address the node reaches runners at: %w", err)
	}
	if opts.BootstrapSecret == "" {
		return nil, fmt.Errorf("the node's bootstrap secret is required")
	}
	publicHost := ""
	if opts.PublicURL != "" {
		public, err := absoluteHTTP(opts.PublicURL)
		if err != nil {
			return nil, fmt.Errorf("the node's public address: %w", err)
		}
		publicHost = public.Host
	}
	if opts.Version == "" {
		opts.Version = "openpool-edge"
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	return &Registrar{
		registry:   registry,
		node:       node,
		publicHost: publicHost,
		bootstrap:  opts.BootstrapSecret,
		runnerBase: strings.TrimRight(runnerBase.String(), "/"),
		version:    opts.Version,
		override:   opts.Interval,
		// The node's answer is the answer: a redirect is not followed, so the
		// bootstrap secret goes nowhere but the address configured.
		client:   &http.Client{Timeout: nodeRequestTimeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
		log:      opts.Logger,
		interval: defaultHeartbeatInterval,
	}, nil
}

func absoluteHTTP(raw string) (*url.URL, error) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return nil, fmt.Errorf("%q is not an absolute http or https URL", raw)
	}
	return u, nil
}

// Run heartbeats until ctx ends, then unregisters from the node. A heartbeat
// goes out on the node's interval, and at once when a runner comes, goes, or
// changes state, so that the node learns of a suspension without waiting.
func (n *Registrar) Run(ctx context.Context) {
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			n.unregister()
			return
		case <-timer.C:
		case <-n.registry.Changed():
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		}
		again := n.Beat(ctx)
		wait := n.currentInterval()
		if again {
			// The node lists a runner's apps only from its second heartbeat.
			wait = 0
		}
		timer.Reset(wait)
	}
}

func (n *Registrar) currentInterval() time.Duration {
	if n.override > 0 {
		return n.override
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.interval
}

// Beat sends one heartbeat. It reports whether another should follow at once:
// after a registration, which the node confirms with the next heartbeat, and
// after the node says it no longer knows this runner.
func (n *Registrar) Beat(ctx context.Context) (again bool) {
	apps := n.registry.nodeApps(n.runnerBase)
	if len(apps) > maxNodeApps {
		n.log.Error("more active runners than one runner may register with the node; the rest are not offered", "active", len(apps), "limit", maxNodeApps)
		apps = apps[:maxNodeApps]
	}

	n.mu.Lock()
	registering := n.runnerID == ""
	body := nodeHeartbeat{RunnerID: n.runnerID, Version: n.version, Apps: apps}
	auth := n.bootstrap
	if !registering {
		n.seq++
		seq := n.seq
		body.Seq = &seq
		auth = n.credential
	}
	n.mu.Unlock()

	answer, status, err := n.post(ctx, "/runners/heartbeat", auth, body)
	switch {
	case err != nil:
		n.failed("the node did not answer the heartbeat", "err", err)
		return false
	case status == http.StatusOK:
	case !registering && (status == http.StatusUnauthorized || status == http.StatusNotFound):
		// The node restarted, or let this runner expire. Register again; the
		// members' tunnels are untouched.
		n.log.Warn("the node no longer knows the edge; registering again", "status", status)
		n.forget()
		n.registry.setNodeSessions(nil)
		return true
	case status == http.StatusConflict && answer.Seq != nil:
		// The node has seen a later sequence number than this one. Carry on
		// from the one it names.
		n.mu.Lock()
		n.seq = *answer.Seq
		n.mu.Unlock()
		return true
	default:
		n.failed("the node refused the heartbeat", "status", status, "error", answer.Error, "apps", len(apps))
		return false
	}

	n.mu.Lock()
	if registering {
		if answer.RunnerID == "" || answer.HeartbeatSecret == "" {
			n.mu.Unlock()
			n.failed("the node's answer to the registration lacks runner_id or heartbeat_secret")
			return false
		}
		n.runnerID, n.credential, n.seq = answer.RunnerID, answer.HeartbeatSecret, 0
		n.log.Info("registered with the node", "runner_id", answer.RunnerID, "node", n.node.String())
	}
	if d, err := time.ParseDuration(answer.HeartbeatInterval); err == nil && d > 0 {
		n.interval = d
	}
	if n.failing {
		n.failing = false
		n.log.Info("heartbeats to the node are answered again")
	}
	n.mu.Unlock()

	sessions := make(map[string][]string, len(answer.Apps))
	for _, app := range answer.Apps {
		sessions[app.ID] = app.SessionIDs
	}
	n.registry.setNodeSessions(sessions)
	n.registry.setNodePublicURL(answer.Orchestrator)
	n.refreshPrices(ctx)
	return registering
}

func (n *Registrar) failed(msg string, args ...any) {
	n.mu.Lock()
	n.failing = true
	n.mu.Unlock()
	n.log.Error(msg, args...)
}

func (n *Registrar) forget() {
	n.mu.Lock()
	n.runnerID, n.credential, n.seq = "", "", 0
	n.mu.Unlock()
}

// Registered says whether the node has accepted the edge as a runner.
func (n *Registrar) Registered() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.runnerID != ""
}

func (n *Registrar) unregister() {
	n.mu.Lock()
	runnerID, credential := n.runnerID, n.credential
	n.runnerID, n.credential = "", ""
	n.mu.Unlock()
	if runnerID == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, status, err := n.post(ctx, "/runners/"+url.PathEscape(runnerID)+"/unregister", credential, nil); err != nil || status != http.StatusOK {
		n.log.Warn("could not unregister from the node; it will let the edge's runners expire", "status", status, "err", err)
		return
	}
	n.log.Info("unregistered from the node", "runner_id", runnerID)
}

// post sends one request to the node and decodes its answer, which is JSON on
// success and on refusal alike. The Authorization value is sent as it is:
// the node compares it whole.
func (n *Registrar) post(ctx context.Context, path, auth string, body any) (nodeAnswer, int, error) {
	var payload io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return nodeAnswer{}, 0, err
		}
		payload = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, n.node.JoinPath(path).String(), payload)
	if err != nil {
		return nodeAnswer{}, 0, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if n.publicHost != "" {
		req.Host = n.publicHost
	}
	req.Header.Set("Authorization", auth)
	res, err := n.client.Do(req)
	if err != nil {
		return nodeAnswer{}, 0, err
	}
	defer res.Body.Close()
	data, err := io.ReadAll(io.LimitReader(res.Body, maxNodeResponse))
	if err != nil {
		return nodeAnswer{}, res.StatusCode, err
	}
	var answer nodeAnswer
	if len(bytes.TrimSpace(data)) > 0 {
		if err := json.Unmarshal(data, &answer); err != nil && res.StatusCode == http.StatusOK {
			return nodeAnswer{}, res.StatusCode, fmt.Errorf("the node's answer is not JSON: %w", err)
		}
	}
	return answer, res.StatusCode, nil
}

// nodeApps is what the node is told: every active runner, by id. A runner
// that is active and cannot take work now (it says so, or its tunnel is down)
// is listed as unavailable, which keeps it registered and out of discovery.
func (r *Registry) nodeApps(runnerBase string) []nodeApp {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.now()
	apps := make([]nodeApp, 0, len(r.runners))
	for _, run := range r.runners {
		if run.state != StateActive || r.expiredLocked(run, now) {
			continue
		}
		status := "unavailable"
		if run.ready() {
			status = "ready"
		}
		apps = append(apps, nodeApp{
			ID:        run.id,
			RunnerURL: runnerBase + "/r/" + run.id,
			Version:   run.version,
			Metadata:  run.metadata,
			GPU:       cloneGPU(run.gpu),
			Status:    status,
			Mode:      run.mode,
			App:       run.app,
			Capacity:  run.capacity,
			PriceInfo: nodePrice{Price: run.price.Price, Currency: run.price.Currency, Unit: run.price.Unit},
		})
	}
	sort.Slice(apps, func(i, j int) bool { return apps[i].ID < apps[j].ID })
	return apps
}

// setNodeSessions records the sessions the node holds on each runner, from
// its answer to a heartbeat. A runner the answer does not name has none: for
// one that was suspended, that is how its draining is seen to have finished.
func (r *Registry) setNodeSessions(sessions map[string][]string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.now()
	for id, run := range r.runners {
		run.nodeSessions = append([]string(nil), sessions[id]...)
		r.reconcileSessionsLocked(run, run.nodeSessions, now)
	}
}

// refreshPrices reads what the node advertises each runner at, from its own
// /discovery. On-chain that is the operator's price in wei, at the node's own
// conversion rate, which is the price a session is measured at. Off-chain the
// node advertises no price and sessions are worth nothing.
func (n *Registrar) refreshPrices(ctx context.Context) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, n.node.JoinPath("discovery").String(), nil)
	if err != nil {
		return
	}
	if n.publicHost != "" {
		req.Host = n.publicHost
	}
	res, err := n.client.Do(req)
	if err != nil {
		n.log.Warn("the node's discovery did not answer; runners keep the prices last read", "err", err)
		return
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		n.log.Warn("the node's discovery answered with an error; runners keep the prices last read, and a session of a runner with no price is booked as worth nothing. If the node has a ServiceURL, OPENPOOL_EDGE_NODE_PUBLIC_URL must be the same address",
			"status", res.StatusCode)
		return
	}
	var entries []struct {
		Runners []struct {
			URL       string `json:"url"`
			PriceInfo struct {
				Price    json.Number `json:"price"`
				Currency string      `json:"currency"`
				Unit     string      `json:"unit"`
			} `json:"price_info"`
		} `json:"runners"`
	}
	if err := json.NewDecoder(io.LimitReader(res.Body, maxNodeResponse)).Decode(&entries); err != nil {
		n.log.Warn("the node's discovery is not what was expected; runners keep the prices last read", "err", err)
		return
	}
	prices := make(map[string]weiPrice)
	for _, entry := range entries {
		for _, runner := range entry.Runners {
			id := appIDFromURL(runner.URL)
			wei, ok := new(big.Int).SetString(runner.PriceInfo.Price.String(), 10)
			if id == "" || !ok || wei.Sign() <= 0 || runner.PriceInfo.Currency != "wei" {
				continue
			}
			if unit := runner.PriceInfo.Unit; unit == "seconds" || unit == "fixed" {
				prices[id] = weiPrice{wei: wei, unit: unit}
			}
		}
	}
	n.registry.setWeiPrices(prices)
}

// appIDFromURL finds the app's id in an address the node advertises,
// …/apps/<id>/….
func appIDFromURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	parts := strings.Split(strings.Trim(u.Path, "/"), "/")
	for i := 0; i+1 < len(parts); i++ {
		if parts[i] == "apps" {
			id, err := url.PathUnescape(parts[i+1])
			if err != nil {
				return ""
			}
			return id
		}
	}
	return ""
}
