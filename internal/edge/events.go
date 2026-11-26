package edge

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"
)

// The pool service keeps its books from events: who registered, what state
// they are in, and above all every session and what it was worth. The event
// types, their fields and the envelope are those of docs/live-runner-pool.md,
// change 6, which the pool service's ledger already reads.
//
// What differs from the fork's orchestrator, which wrote these events
// before: a session's fee is measured here, not debited (see sessions.go);
// only a session's totals are reported, not each debit, which the ledger
// already settles from; and a redeemed ticket is not an event at all, since
// the pool service reads those from the chain.

// The event types the edge writes.
const (
	EventRegistered      = "live_runner_registered"
	EventStateChanged    = "live_runner_state_changed"
	EventRemoved         = "live_runner_removed"
	EventSessionReserved = "live_runner_session_reserved"
	EventSessionReleased = "live_runner_session_released"
)

const (
	// eventQueueSize is how many events may wait to be published. Events are
	// raised where things happen, often under the registry's lock, so raising
	// one never waits: it is queued, or dropped and logged.
	eventQueueSize     = 4096
	roundCacheFor      = 30 * time.Second
	publishTimeout     = 15 * time.Second
	flushOnStopTimeout = 5 * time.Second
)

// Publisher sends one event to where the pool service reads them. Events
// with the same key must arrive in the order they were sent.
type Publisher interface {
	Publish(ctx context.Context, key string, value []byte) error
}

// Emitter queues events and publishes them in order.
type Emitter struct {
	publisher   Publisher
	orchAddress string
	round       RoundSource
	log         *slog.Logger
	queue       chan map[string]any
	dropped     atomic.Int64

	mu          sync.Mutex
	cachedRound int64
	roundAt     time.Time
	now         func() time.Time
}

// NewEmitter returns an emitter that publishes through publisher. round may
// be nil, for a region with no chain: events then carry no round.
func NewEmitter(publisher Publisher, orchAddress string, round RoundSource, log *slog.Logger) *Emitter {
	if log == nil {
		log = slog.Default()
	}
	return &Emitter{publisher: publisher, orchAddress: orchAddress, round: round, log: log, queue: make(chan map[string]any, eventQueueSize), now: time.Now}
}

// emit queues an event. It never waits, and is safe on a nil emitter, which
// is an edge that was given nowhere to publish.
func (e *Emitter) emit(eventType string, at time.Time, runnerID, memberID, app string, fields map[string]any) {
	if e == nil {
		return
	}
	event := map[string]any{
		"event_id":     newEventID(),
		"event_type":   eventType,
		"orch_address": e.orchAddress,
		"ts_ms":        at.UnixMilli(),
		"runner_id":    runnerID,
		"member_id":    memberID,
		"app":          app,
	}
	for name, value := range fields {
		event[name] = value
	}
	select {
	case e.queue <- event:
	default:
		e.drop(event, "the queue of events waiting to be published is full")
	}
}

// drop gives up on an event. The whole event goes to the log, so that the
// record can be rebuilt from it: the pool service takes events uploaded to
// POST /v1/orchestrator/events, and taking one twice changes nothing.
func (e *Emitter) drop(event map[string]any, why string) {
	e.dropped.Add(1)
	data, _ := json.Marshal(event)
	e.log.Error("event not published", "why", why, "event", string(data))
}

// Dropped is how many events were given up on.
func (e *Emitter) Dropped() int64 { return e.dropped.Load() }

// Run publishes queued events until ctx ends, then publishes what is still
// queued, for a few seconds at most.
func (e *Emitter) Run(ctx context.Context) {
	for {
		select {
		case event := <-e.queue:
			e.publish(ctx, event)
		case <-ctx.Done():
			flush, cancel := context.WithTimeout(context.Background(), flushOnStopTimeout)
			defer cancel()
			for {
				select {
				case event := <-e.queue:
					e.publish(flush, event)
				default:
					return
				}
			}
		}
	}
}

func (e *Emitter) publish(ctx context.Context, event map[string]any) {
	if e.round != nil {
		round, ok := e.currentRound(ctx)
		if !ok {
			e.drop(event, "the round is not known")
			return
		}
		event["round"] = round
	}
	data, err := json.Marshal(event)
	if err != nil {
		e.drop(event, err.Error())
		return
	}
	key, _ := event["runner_id"].(string)
	publishCtx, cancel := context.WithTimeout(ctx, publishTimeout)
	defer cancel()
	if err := e.publisher.Publish(publishCtx, key, data); err != nil {
		e.drop(event, err.Error())
	}
}

// currentRound is the round events are stamped with. Windows are counted in
// rounds, so an event without one could never be paid: when the round cannot
// be read the last one read is used, a round being about a day long, and
// before any was read the event waits. It gives up only when ctx ends.
func (e *Emitter) currentRound(ctx context.Context) (int64, bool) {
	wait := time.Second
	for {
		e.mu.Lock()
		round, age := e.cachedRound, e.now().Sub(e.roundAt)
		e.mu.Unlock()
		if round > 0 && age < roundCacheFor {
			return round, true
		}
		fresh, err := e.round(ctx)
		if err == nil && fresh > 0 {
			e.mu.Lock()
			e.cachedRound, e.roundAt = fresh, e.now()
			e.mu.Unlock()
			return fresh, true
		}
		if round > 0 {
			e.log.Warn("the round could not be read; using the last one read", "round", round, "err", err)
			return round, true
		}
		e.log.Warn("the round is not known yet; events are waiting", "err", err)
		select {
		case <-ctx.Done():
			return 0, false
		case <-time.After(wait):
		}
		if wait < 15*time.Second {
			wait *= 2
		}
	}
}

// newEventID is a random UUID, by which the pool service drops an event it
// has already taken.
func newEventID() string {
	b := randomBytes(16)
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}
