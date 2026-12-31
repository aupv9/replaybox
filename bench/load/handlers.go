package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

const inboxSchema = `CREATE TABLE IF NOT EXISTS inbox (
  consumer    text NOT NULL,
  event_id    uuid NOT NULL,
  received_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (consumer, event_id)
)`

const maxInboxBatch = 1000

type inboxResult struct {
	isNew bool
	err   error
}

type inboxEntry struct {
	id   uuid.UUID
	done chan inboxResult
}

type handlers struct {
	ledger *ledger
	work   time.Duration
	inbox  *pgxpool.Pool
	queue  chan inboxEntry
	ports  []string
	// What to answer. Anything but a 2xx is sent at once, before any work.
	status atomic.Int32
}

func startHandlers(l *ledger, inboxURL string, ports []string, work time.Duration) (*handlers, error) {
	inbox, err := pgxpool.New(context.Background(), inboxURL)
	if err != nil {
		return nil, err
	}
	if _, err := inbox.Exec(context.Background(), inboxSchema); err != nil {
		return nil, err
	}
	h := &handlers{ledger: l, work: work, inbox: inbox, queue: make(chan inboxEntry, 65536), ports: ports}
	h.status.Store(http.StatusNoContent)
	go h.writeInbox()

	mux := http.NewServeMux()
	mux.HandleFunc("POST /internal/outbox", h.deliver)
	mux.HandleFunc("POST /ledger", h.external)
	failed := make(chan error, len(ports))
	for _, port := range ports {
		server := &http.Server{Addr: "127.0.0.1:" + port, Handler: mux, Protocols: &http.Protocols{}}
		server.Protocols.SetHTTP1(true)
		server.Protocols.SetUnencryptedHTTP2(true)
		go func() { failed <- server.ListenAndServe() }()
	}
	select {
	case err := <-failed:
		return nil, err
	case <-time.After(100 * time.Millisecond):
		return h, nil
	}
}

func (h *handlers) deliver(w http.ResponseWriter, r *http.Request) {
	started := now()
	if _, err := io.Copy(io.Discard, r.Body); err != nil {
		return
	}
	if status := int(h.status.Load()); status/100 != 2 {
		w.WriteHeader(status)
		return
	}
	text := r.Header.Get("Idempotency-Key")
	id, err := uuid.Parse(text)
	if err != nil {
		http.Error(w, "Idempotency-Key must be a UUID", http.StatusBadRequest)
		return
	}
	var e *event
	if r.Header.Get("Calibration") == "" {
		if e = h.ledger.begin(text); e == nil {
			w.WriteHeader(http.StatusNotFound)
			return
		}
	}
	time.Sleep(h.work)
	entry := inboxEntry{id, make(chan inboxResult, 1)}
	h.queue <- entry
	result := <-entry.done
	if e != nil {
		at := now()
		if result.err != nil {
			at = 0
		}
		h.ledger.end(e, started, at, result.isNew)
	}
	if result.err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// writeInbox shares one commit among all deliveries that wait for one, so that the
// handlers do not become the bottleneck. Nothing is acknowledged before that commit.
func (h *handlers) writeInbox() {
	for first := range h.queue {
		batch := []inboxEntry{first}
		for len(batch) < maxInboxBatch && len(h.queue) > 0 {
			batch = append(batch, <-h.queue)
		}
		ids := make([]uuid.UUID, len(batch))
		for i, entry := range batch {
			ids[i] = entry.id
		}
		isNew, err := h.insert(ids)
		for _, entry := range batch {
			entry.done <- inboxResult{isNew[entry.id], err}
			delete(isNew, entry.id)
		}
	}
}

func (h *handlers) insert(ids []uuid.UUID) (map[uuid.UUID]bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	rows, err := h.inbox.Query(ctx, `INSERT INTO inbox (consumer, event_id)
		SELECT 'bench', id FROM unnest($1::uuid[]) id
		ON CONFLICT DO NOTHING RETURNING event_id`, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	isNew := map[uuid.UUID]bool{}
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		isNew[id] = true
	}
	return isNew, rows.Err()
}

// external takes "<id> <started> <acked>" lines from a consumer that has its own handler.
func (h *handlers) external(w http.ResponseWriter, r *http.Request) {
	lines := bufio.NewScanner(r.Body)
	for lines.Scan() {
		var id string
		var started, acked int64
		if _, err := fmt.Sscan(lines.Text(), &id, &started, &acked); err != nil {
			http.Error(w, "malformed line", http.StatusBadRequest)
			return
		}
		h.ledger.external(id, started, acked)
	}
	w.WriteHeader(http.StatusNoContent)
}

type calibration struct {
	Concurrency int          `json:"concurrency"`
	PerSecond   float64      `json:"per_second"`
	RoundTrip   distribution `json:"round_trip"`
}

// calibrate measures what the handlers can take when no outbox is involved.
func (h *handlers) calibrate(concurrency int, duration time.Duration) (calibration, error) {
	client := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: concurrency}}
	defer client.CloseIdleConnections()
	body := strings.Repeat("x", 1200)
	started := time.Now()
	var mu sync.Mutex
	var all []int64
	var failure error
	var wait sync.WaitGroup
	for i := range concurrency {
		url := "http://127.0.0.1:" + h.ports[i%len(h.ports)] + "/internal/outbox"
		wait.Go(func() {
			var own []int64
			for time.Since(started) < duration {
				begin := now()
				request, _ := http.NewRequest(http.MethodPost, url, strings.NewReader(body))
				request.Header.Set("Idempotency-Key", uuid.NewString())
				request.Header.Set("Calibration", "1")
				response, err := client.Do(request)
				if err == nil {
					response.Body.Close()
					if response.StatusCode != http.StatusNoContent {
						err = errors.New(response.Status)
					}
				}
				if err != nil {
					mu.Lock()
					failure = err
					mu.Unlock()
					return
				}
				own = append(own, now()-begin)
			}
			mu.Lock()
			all = slices.Concat(all, own)
			mu.Unlock()
		})
	}
	wait.Wait()
	rate := float64(len(all)) / time.Since(started).Seconds()
	return calibration{concurrency, rate, distribute(all)}, failure
}
