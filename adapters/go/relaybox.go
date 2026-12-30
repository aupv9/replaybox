// Package relaybox ghi event vào outbox trong transaction database/sql của caller.
package relaybox

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
)

// Enqueue ghi một event trên tx, không tự commit, và trả về UUID của event.
// payload được serialize bằng encoding/json; dùng json.RawMessage nếu đã có sẵn JSON.
// Nếu Enqueue lỗi, caller phải rollback toàn transaction.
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
