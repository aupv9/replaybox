// Package handler receives events and applies each one once, even when it is delivered
// again.
//
// The inbox row and the registered function share one transaction, and the response is
// sent only after commit. Redelivery of a committed event finds its inbox row and is
// acknowledged without calling the function.
package handler

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/netip"
	"regexp"
	"runtime/debug"
	"strconv"
	"time"
)

const (
	path    = "/internal/outbox"
	maxBody = 1024 * 1024
	// Shorter than the time after which the worker gives up on a request.
	startTimeout = 3 * time.Second
)

var uuidText = regexp.MustCompile(`^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$`)

type Event struct {
	ID       string
	Key      string
	Type     string
	Sequence int64
	Headers  map[string]string
	Payload  json.RawMessage
	// Failure says why the event is about to be given up. Only set for a fallback.
	Failure string
}

type function func(ctx context.Context, tx *sql.Tx, event Event) error

// Handlers is an http.Handler for /internal/outbox and /internal/outbox/fallback.
type Handlers struct {
	consumer  string
	db        *sql.DB
	functions map[string]map[string]function
}

// New returns Handlers without any function. The consumer is part of the inbox key and
// must be the same across replicas and releases.
func New(consumer string, db *sql.DB) *Handlers {
	return &Handlers{consumer, db, map[string]map[string]function{path: {}, path + "/fallback": {}}}
}

// On registers the function for one event type. The payload is decoded into T.
func On[T any](h *Handlers, kind string, f func(ctx context.Context, tx *sql.Tx, event Event, payload T) error) {
	register(h, path, kind, f)
}

// Fallback registers the function to call before the worker gives up on an event. It needs
// fallback = true in relaybox.policy and is not called if the event was applied after all.
func Fallback[T any](h *Handlers, kind string, f func(ctx context.Context, tx *sql.Tx, event Event, payload T) error) {
	register(h, path+"/fallback", kind, f)
}

func register[T any](h *Handlers, path, kind string, f func(context.Context, *sql.Tx, Event, T) error) {
	if h.functions[path][kind] != nil {
		panic("handler: " + kind + " already has a function")
	}
	h.functions[path][kind] = func(ctx context.Context, tx *sql.Tx, event Event) error {
		var payload T
		if err := json.Unmarshal(event.Payload, &payload); err != nil {
			return &rejected{http.StatusBadRequest, "invalid payload", err}
		}
		return f(ctx, tx, event, payload)
	}
}

// Permanent marks an error that trying again cannot help. The response is 422.
func Permanent(err error) error {
	return &rejected{http.StatusUnprocessableEntity, "permanent error", err}
}

type rejected struct {
	status int
	reason string
	cause  error
}

func (r *rejected) Error() string { return r.reason }
func (r *rejected) Unwrap() error { return r.cause }

func (h *Handlers) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	functions, found := h.functions[r.URL.Path]
	switch {
	case !found:
		w.WriteHeader(http.StatusNotFound)
	case !fromThisHost(r):
		slog.Warn("relaybox: refused a request that did not come from this host")
		w.WriteHeader(http.StatusForbidden)
	case r.Method != http.MethodPost:
		w.WriteHeader(http.StatusMethodNotAllowed)
	default:
		w.WriteHeader(h.receive(w, r, functions))
	}
}

func (h *Handlers) receive(w http.ResponseWriter, r *http.Request, functions map[string]function) int {
	event, err := parse(w, r)
	if err == nil {
		err = h.apply(r.Context(), event, functions[event.Type])
	}
	if err == nil {
		return http.StatusNoContent
	}
	// The message may quote the payload.
	status, reason := http.StatusInternalServerError, fmt.Sprintf("%T", err)
	var known *rejected
	if errors.As(err, &known) {
		status, reason = known.status, known.reason
	}
	slog.Warn("relaybox: event failed", "id", event.ID, "status", status, "reason", reason)
	slog.Debug("relaybox: event failed", "id", event.ID, "error", err, "cause", errors.Unwrap(err))
	return status
}

func (h *Handlers) apply(ctx context.Context, event Event, f function) (err error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	timeout := time.AfterFunc(startTimeout, cancel)
	tx, isNew, err := h.begin(ctx, event)
	if tx != nil {
		// Does nothing after a commit.
		defer tx.Rollback()
	}
	if err == nil && !timeout.Stop() {
		err = context.DeadlineExceeded
	}
	if err != nil {
		// Nothing depended on the event yet, so no other event would fare better. 503
		// pauses the worker and is retried without limit.
		return &rejected{http.StatusServiceUnavailable, fmt.Sprintf("no inbox: %T", err), err}
	}
	if isNew {
		if f == nil {
			return &rejected{http.StatusNotImplemented, fmt.Sprintf("no function for type %q", event.Type), nil}
		}
		if err := call(ctx, tx, event, f); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (h *Handlers) begin(ctx context.Context, event Event) (*sql.Tx, bool, error) {
	tx, err := h.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, false, err
	}
	// A concurrent delivery of the same id waits here until the first one ends.
	result, err := tx.ExecContext(ctx,
		"INSERT INTO inbox (consumer, event_id) VALUES ($1, $2) ON CONFLICT DO NOTHING",
		h.consumer, event.ID)
	if err != nil {
		return tx, false, err
	}
	rows, err := result.RowsAffected()
	return tx, rows == 1, err
}

func call(ctx context.Context, tx *sql.Tx, event Event, f function) (err error) {
	defer func() {
		if value := recover(); value != nil {
			err = &rejected{http.StatusInternalServerError, "panic", fmt.Errorf("%v\n%s", value, debug.Stack())}
		}
	}()
	return f(ctx, tx, event)
}

func parse(w http.ResponseWriter, r *http.Request) (Event, error) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
	if tooLarge := new(http.MaxBytesError); errors.As(err, &tooLarge) {
		return Event{}, &rejected{http.StatusRequestEntityTooLarge, "body too large", err}
	}
	var envelope struct {
		ID, Type, Sequence string
		Key                *string
		Headers            map[string]string
		Payload            json.RawMessage
	}
	if err == nil {
		err = json.Unmarshal(body, &envelope)
	}
	sequence, sequenceErr := strconv.ParseUint(envelope.Sequence, 10, 63)
	if err != nil || sequenceErr != nil || envelope.Key == nil || envelope.Type == "" ||
		envelope.Payload == nil || !uuidText.MatchString(envelope.ID) {
		return Event{}, &rejected{http.StatusBadRequest, "malformed envelope", err}
	}
	if r.Header.Get("Idempotency-Key") != envelope.ID {
		return Event{}, &rejected{http.StatusBadRequest, "Idempotency-Key does not match the event id", nil}
	}
	return Event{
		ID:       envelope.ID,
		Key:      *envelope.Key,
		Type:     envelope.Type,
		Sequence: int64(sequence),
		Headers:  envelope.Headers,
		Payload:  envelope.Payload,
		Failure:  r.Header.Get("Relaybox-Failure"),
	}, nil
}

// Nothing authenticates the sender, so only the worker in the same Pod may be it. Behind a
// proxy every request seems to come from there.
func fromThisHost(r *http.Request) bool {
	for _, name := range []string{"Forwarded", "X-Forwarded-For", "X-Real-Ip"} {
		if r.Header.Get(name) != "" {
			return false
		}
	}
	peer, err := netip.ParseAddrPort(r.RemoteAddr)
	if err != nil {
		return false
	}
	// Not all of 127.0.0.0/8: Istio forwards requests of other hosts from 127.0.0.6.
	address := peer.Addr().Unmap()
	return address == netip.AddrFrom4([4]byte{127, 0, 0, 1}) || address == netip.IPv6Loopback()
}
