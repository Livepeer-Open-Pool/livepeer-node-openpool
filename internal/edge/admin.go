package edge

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// The pool service drives the edge through these endpoints, as it drove the
// go-livepeer fork's orchestrator through its CLI port: the paths and bodies
// are those of docs/live-runner-pool.md, change 4, so the pool service's
// client needs only another address.
//
// Like that port they carry no authentication. They belong on a listener
// only the pool service can reach.

const maxPricesBody = 4 << 20

// RoundSource says which Livepeer round it is.
type RoundSource func(ctx context.Context) (int64, error)

// AdminHandler serves:
//
//	GET  /liveRunner/runners    every registered runner, in every state
//	POST /liveRunner/setState   form: runner_id, state, reason
//	POST /liveRunner/evict      form: runner_id or member_id, reason
//	POST /liveRunner/prices     JSON: {"apps": {"<app>": {"price", "currency", "unit"}}}
//	GET  /currentRound          the round, as a number
//
// and the probe routes, which are in probe.go.
//
// round may be nil, for a region with no chain: /currentRound then answers
// 503.
func (r *Registry) AdminHandler(round RoundSource) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /liveRunner/runners", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(struct {
			Runners []RunnerInfo `json:"runners"`
		}{r.Runners()})
	})
	mux.HandleFunc("POST /liveRunner/setState", func(w http.ResponseWriter, req *http.Request) {
		runnerID, state := strings.TrimSpace(req.PostFormValue("runner_id")), strings.TrimSpace(req.PostFormValue("state"))
		if runnerID == "" || state == "" {
			http.Error(w, "runner_id and state are required", http.StatusBadRequest)
			return
		}
		if err := r.SetState(runnerID, state, req.PostFormValue("reason")); err != nil {
			answer(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /liveRunner/evict", func(w http.ResponseWriter, req *http.Request) {
		runnerID, memberID := strings.TrimSpace(req.PostFormValue("runner_id")), strings.TrimSpace(req.PostFormValue("member_id"))
		reason := req.PostFormValue("reason")
		var err error
		switch {
		case (runnerID == "") == (memberID == ""):
			err = refuse(http.StatusBadRequest, "give runner_id or member_id, not both")
		case runnerID != "":
			err = r.Evict(runnerID, reason)
		default:
			_, err = r.EvictMember(memberID, reason)
		}
		if err != nil {
			answer(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /liveRunner/prices", func(w http.ResponseWriter, req *http.Request) {
		var table struct {
			Apps map[string]Price `json:"apps"`
		}
		decoder := json.NewDecoder(http.MaxBytesReader(w, req.Body, maxPricesBody))
		if err := decoder.Decode(&table); err != nil {
			http.Error(w, "the price table is not valid JSON: "+err.Error(), http.StatusBadRequest)
			return
		}
		if err := r.SetPrices(table.Apps); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		r.log.Info("prices set", "apps", len(table.Apps))
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /currentRound", func(w http.ResponseWriter, req *http.Request) {
		if round == nil {
			http.Error(w, "no round: this edge is not told where the node's metrics are", http.StatusServiceUnavailable)
			return
		}
		current, err := round(req.Context())
		if err != nil {
			r.log.Warn("the round is not known", "err", err)
			http.Error(w, "could not query current round: "+err.Error(), http.StatusServiceUnavailable)
			return
		}
		_, _ = io.WriteString(w, strconv.FormatInt(current, 10))
	})
	r.registerProbeRoutes(mux)
	return mux
}

// Evict removes one runner: its tunnel is closed and its heartbeat secret no
// longer works. If it registers again the pool service is asked again, which
// is where a ban lives.
func (r *Registry) Evict(runnerID, reason string) error {
	r.mu.Lock()
	run := r.runners[runnerID]
	if run == nil {
		r.mu.Unlock()
		return refuse(http.StatusNotFound, "runner not found")
	}
	t := r.evictLocked(run, reason)
	r.mu.Unlock()
	t.closeWithReason("removed")
	return nil
}

// EvictMember removes every runner of a member and returns how many.
func (r *Registry) EvictMember(memberID, reason string) (int, error) {
	r.mu.Lock()
	var tunnels []*tunnel
	for _, run := range r.runners {
		if run.memberID == memberID {
			tunnels = append(tunnels, r.evictLocked(run, reason))
		}
	}
	r.mu.Unlock()
	for _, t := range tunnels {
		t.closeWithReason("removed")
	}
	if len(tunnels) == 0 {
		return 0, refuse(http.StatusNotFound, "no runner of that member")
	}
	return len(tunnels), nil
}

func (r *Registry) evictLocked(run *runner, reason string) *tunnel {
	r.log.Info("runner evicted", "runner_id", run.id, "app", run.app, "member_id", run.memberID, "reason", reason)
	return r.removeLocked(run, "evicted", reason)
}

// NodeRound reads the round from livepeer/node's own metrics, at
// metricsURL/metrics. The node follows the chain; the edge does not, and
// needs no RPC of its own for this.
func NodeRound(metricsURL string) (RoundSource, error) {
	base, err := absoluteHTTP(metricsURL)
	if err != nil {
		return nil, fmt.Errorf("the node's metrics address: %w", err)
	}
	client := &http.Client{Timeout: 3 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	target := base.JoinPath("metrics").String()
	return func(ctx context.Context) (int64, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
		if err != nil {
			return 0, err
		}
		res, err := client.Do(req)
		if err != nil {
			return 0, fmt.Errorf("the node's metrics did not answer: %w", err)
		}
		defer res.Body.Close()
		if res.StatusCode != http.StatusOK {
			return 0, fmt.Errorf("the node's metrics answered %d", res.StatusCode)
		}
		return roundFromMetrics(io.LimitReader(res.Body, 16<<20))
	}, nil
}

// roundMetric is the gauge livepeer/node sets to the round of its last look
// at the chain. An off-chain node does not have it.
const roundMetric = "livepeer_chain_snapshot_round"

// roundFromMetrics finds the round in Prometheus's text format.
func roundFromMetrics(metrics io.Reader) (int64, error) {
	scanner := bufio.NewScanner(metrics)
	scanner.Buffer(make([]byte, 64<<10), 1<<20)
	for scanner.Scan() {
		line := scanner.Text()
		if !strings.HasPrefix(line, roundMetric) {
			continue
		}
		rest := line[len(roundMetric):]
		// The name is followed by its labels or by the value: anything else
		// is a longer name that merely starts the same way.
		if rest == "" || (rest[0] != '{' && rest[0] != ' ') {
			continue
		}
		if end := strings.LastIndexByte(rest, '}'); end >= 0 {
			rest = rest[end+1:]
		}
		fields := strings.Fields(rest)
		if len(fields) == 0 {
			continue
		}
		value, err := strconv.ParseFloat(fields[0], 64)
		if err != nil || value != float64(int64(value)) {
			return 0, fmt.Errorf("the node reports a round that is not a whole number: %q", fields[0])
		}
		if value <= 0 {
			return 0, fmt.Errorf("the node has not seen the chain yet")
		}
		return int64(value), nil
	}
	if err := scanner.Err(); err != nil {
		return 0, err
	}
	return 0, fmt.Errorf("the node reports no round: it is off-chain, or has not seen the chain yet")
}
