package main

import (
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

type state int8

const (
	pending state = iota // COMMIT has not been answered yet.
	committed
	rolledBack
	unknown // The connection broke during COMMIT.
)

// event is what is known about one event from both ends.
type event struct {
	id    string
	key   int
	n     int
	phase string
	state state
	// Nanoseconds on the monotonic clock.
	committed, started, acked int64
	deliveries                int
}

type keyState struct {
	applied    int // Highest n whose effect was applied.
	inProgress int // Deliveries of this key running now.
}

type sample struct{ at, committed, acked int64 }

type ledger struct {
	mu     sync.Mutex
	events map[string]*event
	order  []*event
	keys   []keyState

	outOfOrder, overlapping, unexpected int
	handling                            []int64
	samples                             []sample

	committedCount, ackedCount atomic.Int64
}

func newLedger(keys int) *ledger {
	return &ledger{events: map[string]*event{}, keys: make([]keyState, keys+1)}
}

// add must happen before COMMIT is sent: the delivery may win the race with its response.
func (l *ledger) add(id string, key, n int, phase string) *event {
	l.mu.Lock()
	defer l.mu.Unlock()
	e := &event{id: id, key: key, n: n, phase: phase}
	l.events[id] = e
	l.order = append(l.order, e)
	return e
}

func (l *ledger) settle(e *event, s state, at int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	e.state, e.committed = s, at
	if s == committed {
		l.committedCount.Add(1)
		if e.deliveries > 0 && e.acked > 0 {
			l.ackedCount.Add(1)
		}
	}
}

// begin notes that a delivery arrived. It returns nil for an event nobody enqueued.
func (l *ledger) begin(id string) *event {
	l.mu.Lock()
	defer l.mu.Unlock()
	e := l.events[id]
	if e == nil {
		l.unexpected++
		return nil
	}
	k := &l.keys[e.key]
	if k.inProgress > 0 {
		l.overlapping++
	}
	k.inProgress++
	return e
}

// end notes the moment just before the handler acknowledges, or gives up when at is 0.
func (l *ledger) end(e *event, started, at int64, isNew bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	k := &l.keys[e.key]
	k.inProgress--
	if at == 0 {
		return
	}
	e.deliveries++
	l.handling = append(l.handling, at-started)
	if isNew {
		if e.n <= k.applied {
			l.outOfOrder++
		}
		k.applied = max(k.applied, e.n)
	}
	if e.acked == 0 {
		e.started, e.acked = started, at
		if e.state == committed {
			l.ackedCount.Add(1)
		}
	}
}

// external books a delivery that another process handled.
func (l *ledger) external(id string, started, at int64) {
	if e := l.begin(id); e != nil {
		l.mu.Lock()
		isNew := e.deliveries == 0
		l.mu.Unlock()
		l.end(e, started, at, isNew)
	}
}

func (l *ledger) sample() {
	for range time.Tick(200 * time.Millisecond) {
		s := sample{now(), l.committedCount.Load(), l.ackedCount.Load()}
		l.mu.Lock()
		l.samples = append(l.samples, s)
		l.mu.Unlock()
	}
}

func (l *ledger) outstanding() int64 { return l.committedCount.Load() - l.ackedCount.Load() }

type drained struct {
	Seconds     float64 `json:"seconds"`
	Outstanding int64   `json:"outstanding"`
}

// drain waits until no more than target committed events are undelivered.
func (l *ledger) drain(timeout time.Duration, target int64) drained {
	started := time.Now()
	for l.outstanding() > target && time.Since(started) < timeout {
		time.Sleep(5 * time.Millisecond)
	}
	return drained{time.Since(started).Seconds(), l.outstanding()}
}

type distribution struct {
	Count int     `json:"count"`
	P50   float64 `json:"p50_ms"`
	P95   float64 `json:"p95_ms"`
	P99   float64 `json:"p99_ms"`
	Max   float64 `json:"max_ms"`
}

func distribute(nanoseconds []int64) distribution {
	if len(nanoseconds) == 0 {
		return distribution{}
	}
	slices.Sort(nanoseconds)
	at := func(q float64) float64 {
		rank := int(math.Ceil(q*float64(len(nanoseconds)))) - 1
		return math.Round(float64(nanoseconds[max(rank, 0)])/1e4) / 100
	}
	return distribution{len(nanoseconds), at(0.5), at(0.95), at(0.99), at(1)}
}

type phaseReport struct {
	Latency distribution `json:"latency"`
	// Only the keys that do not get the extra load, when there is a hot one.
	OtherKeys distribution `json:"latency_other_keys"`
	// Until the handler sees the event, without the simulated work.
	Pickup          distribution `json:"pickup"`
	AckBeforeCommit int          `json:"ack_before_commit"`
	Undelivered     int          `json:"undelivered"`
	Duplicates      int          `json:"duplicates"`
	MaxBacklog      int64        `json:"max_backlog"`
	FirstCommitNs   int64        `json:"first_commit_ns"`
	LastCommitNs    int64        `json:"last_commit_ns"`
	LastAckNs       int64        `json:"last_ack_ns"`
	// Deliveries per second while the backlog was between 90 % and 10 % of the phase.
	MiddleRate float64 `json:"middle_rate"`
	Backlog    []int64 `json:"backlog_each_second"`
}

func (l *ledger) report(phase string) phaseReport {
	l.mu.Lock()
	defer l.mu.Unlock()
	var r phaseReport
	var latency, other, pickup, acks []int64
	for _, e := range l.order {
		if e.phase != phase || e.state != committed {
			continue
		}
		if r.FirstCommitNs == 0 || e.committed < r.FirstCommitNs {
			r.FirstCommitNs = e.committed
		}
		r.LastCommitNs = max(r.LastCommitNs, e.committed)
		if e.acked == 0 {
			r.Undelivered++
			continue
		}
		r.Duplicates += e.deliveries - 1
		r.LastAckNs = max(r.LastAckNs, e.acked)
		took := e.acked - e.committed
		if took < 0 {
			r.AckBeforeCommit++
			took = 0
		}
		acks = append(acks, e.acked)
		latency = append(latency, took)
		pickup = append(pickup, max(e.started-e.committed, 0))
		if e.key != 0 {
			other = append(other, took)
		}
	}
	r.Latency, r.OtherKeys, r.Pickup = distribute(latency), distribute(other), distribute(pickup)
	if len(acks) > 100 {
		slices.Sort(acks)
		first, last := len(acks)/10, len(acks)*9/10
		r.MiddleRate = float64(last-first) / (float64(acks[last]-acks[first]) / 1e9)
	}
	for i, s := range l.samples {
		if s.at < r.FirstCommitNs || s.at > max(r.LastAckNs, r.LastCommitNs) {
			continue
		}
		r.MaxBacklog = max(r.MaxBacklog, s.committed-s.acked)
		if i%5 == 0 {
			r.Backlog = append(r.Backlog, s.committed-s.acked)
		}
	}
	return r
}

type reconciliation struct {
	Committed  int `json:"committed"`
	RolledBack int `json:"rolled_back"`
	// COMMIT was sent, but the connection broke before the answer.
	Unknown          int `json:"unknown"`
	UnknownDelivered int `json:"unknown_delivered"`
	// These must all be 0.
	Lost                int `json:"lost"`
	RolledBackDelivered int `json:"rolled_back_delivered"`
	OutOfOrder          int `json:"out_of_order"`
	// Allowed, but worth knowing.
	Duplicates  int          `json:"duplicates"`
	Overlapping int          `json:"overlapping"`
	Unexpected  int          `json:"unexpected"`
	Handling    distribution `json:"handling"`
	LostIDs     []string     `json:"lost_ids,omitempty"`
}

func (l *ledger) reconcile() reconciliation {
	l.mu.Lock()
	defer l.mu.Unlock()
	r := reconciliation{
		OutOfOrder: l.outOfOrder, Overlapping: l.overlapping, Unexpected: l.unexpected,
		Handling: distribute(slices.Clone(l.handling)),
	}
	for _, e := range l.order {
		r.Duplicates += max(e.deliveries-1, 0)
		switch {
		case e.state == committed:
			r.Committed++
			if e.deliveries == 0 {
				r.Lost++
				if len(r.LostIDs) < 20 {
					r.LostIDs = append(r.LostIDs, e.id)
				}
			}
		case e.state == unknown:
			r.Unknown++
			if e.deliveries > 0 {
				r.UnknownDelivered++
			}
		default:
			r.RolledBack++
			if e.deliveries > 0 {
				r.RolledBackDelivered++
			}
		}
	}
	return r
}
