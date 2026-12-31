// The Go app of tests/handlers.py.
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"

	handler "github.com/aupv9/replaybox/handlers/go"
	_ "github.com/jackc/pgx/v5/stdlib"
)

type Add struct{ Note, Then string }

func record(ctx context.Context, tx *sql.Tx, event handler.Event, note string) error {
	headers, err := json.Marshal(event.Headers)
	if event.Headers == nil {
		headers = []byte("{}")
	}
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, "INSERT INTO effect VALUES ($1, $2, $3, $4, $5, $6)",
		event.ID, event.Key, event.Type, event.Sequence, string(headers), note)
	return err
}

func add(ctx context.Context, tx *sql.Tx, event handler.Event, payload Add) error {
	if err := record(ctx, tx, event, payload.Note); err != nil {
		return err
	}
	var err error
	switch payload.Then {
	case "fail":
		var open bool
		err = tx.QueryRowContext(ctx, "SELECT EXISTS (SELECT 1 FROM gate)").Scan(&open)
		if err == nil && !open {
			err = errors.New("secret-in-error")
		}
	case "permanent":
		err = handler.Permanent(errors.New("secret-in-error"))
	case "wait":
		_, err = tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock(1)")
	case "swallow":
		_, _ = tx.ExecContext(ctx, "SELECT 1 / 0")
	case "disconnect":
		_, err = tx.ExecContext(ctx, "SELECT pg_terminate_backend(pg_backend_pid())")
	}
	return err
}

func main() {
	db, err := sql.Open("pgx", os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Fatal(err)
	}
	h := handler.New("test", db)
	handler.On(h, "add.v1", add)
	handler.Fallback(h, "add.v1", func(ctx context.Context, tx *sql.Tx, event handler.Event, payload Add) error {
		return record(ctx, tx, event, payload.Note+": "+event.Failure)
	})
	handler.On(h, "bare.v1", func(context.Context, *sql.Tx, handler.Event, json.RawMessage) error {
		panic("secret-in-error")
	})

	mux := http.NewServeMux()
	mux.Handle("/internal/outbox", h)
	mux.Handle("/internal/outbox/", h)
	host := os.Getenv("HOST")
	if host == "" {
		host = "127.0.0.1"
	}
	listener, err := net.Listen("tcp", net.JoinHostPort(host, os.Getenv("HANDLER_PORT")))
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("listening on %s:%d\n", host, listener.Addr().(*net.TCPAddr).Port)
	log.Fatal(http.Serve(listener, mux))
}
