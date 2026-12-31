package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log"
	"os"
	"strings"
	"time"

	relaybox "github.com/aupv9/replaybox/adapters/go"
	_ "github.com/jackc/pgx/v5/stdlib"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

const kind = "order.created.v1"

func inTx(ctx context.Context, db *sql.DB, commit bool, write func(tx *sql.Tx) error) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := write(tx); err != nil || !commit {
		return err
	}
	return tx.Commit()
}

func write(db *sql.DB, name string, payload any, commit bool) (id string, err error) {
	ctx := context.Background()
	err = inTx(ctx, db, commit, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, "INSERT INTO business VALUES ($1)", name); err != nil {
			return err
		}
		id, err = relaybox.Enqueue(ctx, tx, name, kind, payload)
		return err
	})
	return id, err
}

func span(state string) context.Context {
	ctx := propagation.TraceContext{}.Extract(context.Background(), propagation.MapCarrier{
		"traceparent": os.Getenv("TRACEPARENT"),
		"tracestate":  state,
	})
	if !trace.SpanContextFromContext(ctx).IsValid() {
		log.Fatal("TRACEPARENT is not valid")
	}
	return ctx
}

func main() {
	db, err := sql.Open("pgx", os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()
	payload := json.RawMessage(os.Getenv("PAYLOAD"))
	var headers map[string]string
	if err := json.Unmarshal([]byte(os.Getenv("HEADERS")), &headers); err != nil {
		log.Fatal(err)
	}
	deliverAt, err := time.Parse(time.RFC3339, os.Getenv("DELIVER_AT"))
	if err != nil {
		log.Fatal(err)
	}
	ids := map[string]any{}

	ids["commit"], err = write(db, "go-commit", payload, true)
	if err != nil {
		log.Fatal(err)
	}
	if _, err := write(db, "go-rollback", payload, false); err != nil {
		log.Fatal(err)
	}
	_, err = write(db, "go-invalid", map[string]any{"value": make(chan int)}, true)
	var unsupported *json.UnsupportedTypeError
	if !errors.As(err, &unsupported) {
		log.Fatalf("invalid payload: got error %v", err)
	}

	relaybox.TraceContext = func(ctx context.Context, headers map[string]string) {
		propagation.TraceContext{}.Inject(ctx, propagation.MapCarrier(headers))
	}
	add := func(ctx context.Context, name string, opts ...relaybox.Option) {
		err := inTx(ctx, db, true, func(tx *sql.Tx) (err error) {
			ids[name], err = relaybox.Enqueue(ctx, tx, "go-"+name, kind, payload, opts...)
			return err
		})
		if err != nil {
			log.Fatal(err)
		}
	}
	add(context.Background(), "headers", relaybox.WithHeaders(headers))
	add(context.Background(), "delay", relaybox.WithDeliverAt(deliverAt))

	var events []relaybox.Event
	for n, key := range "bba" {
		events = append(events, relaybox.Event{
			Key: "go-many-" + string(key), Kind: kind, Payload: map[string]int{"n": n},
		})
	}
	ctx := span("")
	err = inTx(ctx, db, true, func(tx *sql.Tx) (err error) {
		if ids["many"], err = relaybox.EnqueueMany(ctx, tx, events, headers); err != nil {
			return err
		}
		none, err := relaybox.EnqueueMany(ctx, tx, nil, nil)
		if len(none) != 0 {
			return errors.New("ids without events")
		}
		return err
	})
	if err != nil {
		log.Fatal(err)
	}

	add(span("vendor=x"), "trace")
	explicit := map[string]string{"TraceParent": os.Getenv("EXPLICIT")}
	add(span("vendor=x"), "explicit", relaybox.WithHeaders(explicit))
	x := strings.Repeat("x", 200)
	add(span("a="+x+",b="+x+",c="+x), "long")
	relaybox.TraceContext = nil
	add(span(""), "plain")

	if err := json.NewEncoder(os.Stdout).Encode(ids); err != nil {
		log.Fatal(err)
	}
}
