package edge

import (
	"math/big"
	"strconv"
	"time"
)

// What a member is paid depends on what their runners' sessions were worth.
// livepeer/node charges the customer and tells nobody what it charged, so
// the edge measures each session itself: how long it lasted, at the price
// the node advertised for the runner when it began.
//
// This is a measurement and not the node's bill. The node charges whole
// seconds between its own accounting ticks; the edge counts the time a
// session actually lasted, however short. The difference does not change what
// customers pay. It decides only how a window's pot is split between
// members, and every member's sessions are measured the same way.
//
// A single-shot runner's session is one request: the node opens a session
// for each. A persistent runner's session lasts from when it is first seen,
// in a request or in the node's list of the runner's sessions, until the
// node no longer lists it.

// weiPrice is a runner's price as the node advertises it on-chain: wei per
// second, or wei per request.
type weiPrice struct {
	wei  *big.Int
	unit string // "seconds" or "fixed"
}

// session is one customer's session on a runner.
type session struct {
	id      string
	sender  string
	started time.Time
	// lastActivity is when a request in the session last began or ended.
	lastActivity time.Time
	inFlight     int
	// listed says the node has listed the session, and missed how many of the
	// node's lists in a row have not had it since.
	listed bool
	missed int
	// price is what the runner cost when the session began; nil with no chain.
	price *weiPrice
}

// requestBegins notes a request the node sent a runner. It opens the session
// the request belongs to if this is the first of it.
func (r *Registry) requestBegins(runnerID, sessionID, sender string) {
	if sessionID == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	run := r.runners[runnerID]
	if run == nil {
		return
	}
	now := r.now()
	s := r.openSessionLocked(run, sessionID, sender, now)
	s.inFlight++
	s.lastActivity = now
}

// requestEnds notes that the request has been answered. For a single-shot
// runner that is the end of the session.
func (r *Registry) requestEnds(runnerID, sessionID string) {
	if sessionID == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	run := r.runners[runnerID]
	if run == nil {
		return // removed meanwhile, and its sessions closed with it
	}
	s := run.sessions[sessionID]
	if s == nil {
		return
	}
	now := r.now()
	s.inFlight--
	s.lastActivity = now
	if run.mode == ModeSingleShot && s.inFlight <= 0 {
		r.closeSessionLocked(run, s, "completed", now)
	}
}

func (r *Registry) openSessionLocked(run *runner, sessionID, sender string, now time.Time) *session {
	if s := run.sessions[sessionID]; s != nil {
		if s.sender == "" {
			s.sender = sender
		}
		return s
	}
	s := &session{id: sessionID, sender: sender, started: now, lastActivity: now, price: run.weiPrice}
	if run.sessions == nil {
		run.sessions = make(map[string]*session)
	}
	run.sessions[sessionID] = s
	fields := map[string]any{"session_id": s.id, "sender": s.sender, "paid": s.price != nil, "via": "runner"}
	if s.price != nil {
		fields["price_info"] = map[string]any{"price": s.price.wei.String(), "currency": "wei", "unit": s.price.unit}
	}
	r.events.emit(EventSessionReserved, now, run.id, run.memberID, run.app, fields)
	return s
}

func (r *Registry) closeSessionLocked(run *runner, s *session, reason string, end time.Time) {
	delete(run.sessions, s.id)
	duration := end.Sub(s.started)
	if duration < 0 {
		duration = 0
	}
	units, fee := "0", new(big.Int)
	if s.price != nil {
		switch s.price.unit {
		case "fixed":
			units, fee = "1", new(big.Int).Set(s.price.wei)
		default:
			// Wei per second, for as long as the session lasted, rounded down to
			// a whole wei. By the nanosecond and not the millisecond: a request
			// answered in less than a millisecond is still work.
			units = strconv.FormatFloat(duration.Seconds(), 'f', 6, 64)
			fee.Mul(s.price.wei, big.NewInt(duration.Nanoseconds()))
			fee.Quo(fee, big.NewInt(int64(time.Second)))
		}
	}
	r.events.emit(EventSessionReleased, end, run.id, run.memberID, run.app, map[string]any{
		"session_id":    s.id,
		"sender":        s.sender,
		"paid":          s.price != nil,
		"duration_ms":   duration.Milliseconds(),
		"reason":        reason,
		"units_total":   units,
		"fee_wei_total": fee.String(),
	})
}

// reconcileSessionsLocked brings a runner's sessions level with the node's
// list of them. A session the node lists is open, whether or not a request
// of it has come by. A session the node listed and lists no more has ended.
// One the node never listed (it began and ended between two lists) has ended
// once two lists have gone by without it and nothing is in flight.
func (r *Registry) reconcileSessionsLocked(run *runner, listed []string, now time.Time) {
	if run.mode == ModeSingleShot {
		return // each request is its own session, opened and closed as it passes
	}
	inList := make(map[string]bool, len(listed))
	for _, id := range listed {
		inList[id] = true
		s := r.openSessionLocked(run, id, "", now)
		s.listed, s.missed = true, 0
	}
	for id, s := range run.sessions {
		if inList[id] || s.inFlight > 0 {
			continue
		}
		s.missed++
		switch {
		case s.listed:
			r.closeSessionLocked(run, s, "stopped", now)
		case s.missed >= 2:
			r.closeSessionLocked(run, s, "stopped", s.lastActivity)
		}
	}
}

// closeSessionsLocked ends every session of a runner that is going away.
func (r *Registry) closeSessionsLocked(run *runner, reason string, now time.Time) {
	for _, s := range run.sessions {
		r.closeSessionLocked(run, s, reason, now)
	}
	for id, probe := range run.probes {
		delete(run.probes, id)
		r.emitProbeReleasedLocked(run, probe, reason, now)
	}
}

// setWeiPrices records what the node advertises each runner at. Sessions
// already open keep the price they began at, as they do on the node.
func (r *Registry) setWeiPrices(prices map[string]weiPrice) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for id, run := range r.runners {
		if price, ok := prices[id]; ok && price.wei != nil && price.wei.Sign() > 0 {
			p := price
			run.weiPrice = &p
		}
	}
}
