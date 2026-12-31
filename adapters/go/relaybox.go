// Package relaybox writes events to the outbox in the caller's transaction.
package relaybox

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

// TraceContext adds the trace context of ctx to headers. It is nil, which means no trace
// context, because this module has no dependencies. Set it once at startup:
//
//	relaybox.TraceContext = func(ctx context.Context, headers map[string]string) {
//		propagation.TraceContext{}.Inject(ctx, propagation.MapCarrier(headers))
//	}
//
// It is not called when the caller gives a traceparent or tracestate header itself.
var TraceContext func(ctx context.Context, headers map[string]string)

// What the W3C asks everyone to pass on. A longer one could exceed the header limit and
// fail the caller's transaction.
const maxTracestate = 512

type options struct {
	headers   map[string]string
	deliverAt *time.Time
}

// An Option changes how one event is written.
type Option func(*options)

// WithHeaders sets headers, which need plain names and printable ASCII values.
func WithHeaders(headers map[string]string) Option {
	return func(o *options) { o.headers = headers }
}

// WithDeliverAt holds the event back until t, and with it later events of the same key.
func WithDeliverAt(t time.Time) Option {
	return func(o *options) { o.deliverAt = &t }
}

// Enqueue writes an event and returns its id.
func Enqueue(ctx context.Context, tx *sql.Tx, key, kind string, payload any, opts ...Option) (string, error) {
	var o options
	for _, opt := range opts {
		opt(&o)
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("relaybox: marshal payload: %w", err)
	}
	headers, err := marshalHeaders(ctx, o.headers)
	if err != nil {
		return "", err
	}
	var id string
	err = tx.QueryRowContext(ctx,
		"SELECT relaybox.enqueue($1, $2, $3::text::jsonb, $4::text::jsonb, $5::timestamptz)::text",
		key, kind, string(body), headers, o.deliverAt,
	).Scan(&id)
	if err != nil {
		return "", fmt.Errorf("relaybox: enqueue: %w", err)
	}
	return id, nil
}

// An Event is one element of EnqueueMany.
type Event struct {
	Key     string `json:"key"`
	Kind    string `json:"kind"`
	Payload any    `json:"payload"`
}

// EnqueueMany writes events in this order, all with the same headers, which may be nil,
// and returns their ids.
func EnqueueMany(ctx context.Context, tx *sql.Tx, events []Event, headers map[string]string) ([]string, error) {
	// Drivers disagree about arrays, so the events travel as JSON.
	list, err := json.Marshal(append([]Event{}, events...))
	if err != nil {
		return nil, fmt.Errorf("relaybox: marshal payload: %w", err)
	}
	shared, err := marshalHeaders(ctx, headers)
	if err != nil {
		return nil, err
	}
	var result []byte
	err = tx.QueryRowContext(ctx, `
		SELECT to_json(relaybox.enqueue_many(
			ARRAY(SELECT e->>'key' FROM json_array_elements(list) WITH ORDINALITY t(e, i) ORDER BY i),
			ARRAY(SELECT e->>'kind' FROM json_array_elements(list) WITH ORDINALITY t(e, i) ORDER BY i),
			ARRAY(SELECT (e->'payload')::jsonb FROM json_array_elements(list) WITH ORDINALITY t(e, i) ORDER BY i),
			$2::text::jsonb
		))::text
		FROM (SELECT $1::text::json AS list) input`,
		string(list), shared,
	).Scan(&result)
	if err != nil {
		return nil, fmt.Errorf("relaybox: enqueue: %w", err)
	}
	var ids []string
	if err := json.Unmarshal(result, &ids); err != nil {
		return nil, fmt.Errorf("relaybox: enqueue: %w", err)
	}
	return ids, nil
}

func marshalHeaders(ctx context.Context, given map[string]string) (string, error) {
	headers := map[string]string{}
	if TraceContext != nil && !hasTraceContext(given) {
		TraceContext(ctx, headers)
		if len(headers["tracestate"]) > maxTracestate {
			delete(headers, "tracestate")
		}
	}
	for name, value := range given {
		headers[name] = value
	}
	text, err := json.Marshal(headers)
	if err != nil {
		return "", fmt.Errorf("relaybox: marshal headers: %w", err)
	}
	return string(text), nil
}

func hasTraceContext(headers map[string]string) bool {
	for name := range headers {
		if strings.EqualFold(name, "traceparent") || strings.EqualFold(name, "tracestate") {
			return true
		}
	}
	return false
}
