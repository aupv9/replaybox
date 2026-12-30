package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"

	relaybox "github.com/aupv9/replaybox/adapters/go"
	_ "github.com/jackc/pgx/v5/stdlib"
)

const kind = "order.created.v1"

// write chạy một transaction rồi commit hoặc rollback theo tham số.
func write(db *sql.DB, name string, payload any, commit bool) (string, error) {
	ctx := context.Background()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, "INSERT INTO business VALUES ($1)", name); err != nil {
		return "", err
	}
	id, err := relaybox.Enqueue(ctx, tx, name, kind, payload)
	if err != nil || !commit {
		return id, err
	}
	return id, tx.Commit()
}

func main() {
	db, err := sql.Open("pgx", os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()
	payload := json.RawMessage(os.Getenv("PAYLOAD"))

	id, err := write(db, "go-commit", payload, true)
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
	fmt.Println(id)
}
