package relaybox

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
)

func Enqueue(ctx context.Context, tx *sql.Tx, key, kind string, payload any) (string, error) {
	body, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("relaybox: marshal payload: %w", err)
	}
	var id string
	err = tx.QueryRowContext(ctx,
		"SELECT relaybox.enqueue($1, $2, $3::text::jsonb)::text", key, kind, string(body),
	).Scan(&id)
	if err != nil {
		return "", fmt.Errorf("relaybox: enqueue: %w", err)
	}
	return id, nil
}
