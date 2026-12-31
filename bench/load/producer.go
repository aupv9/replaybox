package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/bits"
	"math/rand/v2"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

const ordersSchema = `CREATE TABLE IF NOT EXISTS orders (
  key        text NOT NULL,
  n          int NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (key, n)
)`

const kind = "order.changed.v1"
const prefillBatch = 1000

// An outbox enqueues events in the caller's transaction and returns their ids.
type outbox interface {
	enqueue(ctx context.Context, tx pgx.Tx, keys []string, payloads [][]byte) ([]string, error)
}

type relaybox struct{}

func (relaybox) enqueue(ctx context.Context, tx pgx.Tx, keys []string, payloads [][]byte) ([]string, error) {
	var ids []uuid.UUID
	if len(keys) == 1 {
		ids = make([]uuid.UUID, 1)
		row := tx.QueryRow(ctx, "SELECT relaybox.enqueue($1, $2, $3::jsonb)", keys[0], kind, string(payloads[0]))
		if err := row.Scan(&ids[0]); err != nil {
			return nil, err
		}
	} else {
		bodies := make([]string, len(payloads))
		kinds := make([]string, len(payloads))
		for i, payload := range payloads {
			bodies[i], kinds[i] = string(payload), kind
		}
		row := tx.QueryRow(ctx, "SELECT relaybox.enqueue_many($1, $2, $3::text[]::jsonb[], '{}')", keys, kinds, bodies)
		if err := row.Scan(&ids); err != nil {
			return nil, err
		}
	}
	result := make([]string, len(ids))
	for i, id := range ids {
		result[i] = id.String()
	}
	return result, nil
}

// namastack writes the row that Outbox.schedule() writes, like the load generator of the
// project's own performance test. The library itself does a little more work per event.
type namastack struct{}

func (namastack) enqueue(ctx context.Context, tx pgx.Tx, keys []string, payloads [][]byte) ([]string, error) {
	ids := make([]string, len(keys))
	bodies := make([]string, len(keys))
	partitions := make([]int32, len(keys))
	times := make([]time.Time, len(keys))
	for i, key := range keys {
		ids[i] = uuid.NewString()
		bodies[i] = string(payloads[i])
		partitions[i] = int32(murmur3(key) & 0x7fffffff % 256)
		// Records of one key are delivered by creation time, so no two may share it.
		times[i] = time.Now().Add(time.Duration(i) * time.Microsecond)
	}
	_, err := tx.Exec(ctx, `INSERT INTO outbox_record
		(id, status, record_key, record_type, payload, context, created_at, failure_count,
		 next_retry_at, partition_no, handler_id)
		SELECT id, 'NEW', key, 'bench.Payload', body, '{}', at, 0, at, partition, 'bench'
		FROM unnest($1::text[], $2::text[], $3::text[], $4::timestamptz[], $5::int[])
			r (id, key, body, at, partition)`,
		ids, keys, bodies, times, partitions)
	return ids, err
}

// murmur3 is MurmurHash3_x86_32 with seed 0, which assigns keys to partitions.
func murmur3(key string) uint32 {
	const c1, c2 = 0xcc9e2d51, 0x1b873593
	var h, k uint32
	n := len(key) &^ 3
	for i := 0; i < n; i += 4 {
		k = uint32(key[i]) | uint32(key[i+1])<<8 | uint32(key[i+2])<<16 | uint32(key[i+3])<<24
		h ^= bits.RotateLeft32(k*c1, 15) * c2
		h = bits.RotateLeft32(h, 13)*5 + 0xe6546b64
	}
	k = 0
	for i := len(key) - 1; i >= n; i-- {
		k = k<<8 | uint32(key[i])
	}
	h ^= bits.RotateLeft32(k*c1, 15) * c2
	h ^= uint32(len(key))
	h = (h ^ h>>16) * 0x85ebca6b
	h = (h ^ h>>13) * 0xc2b2ae35
	return h ^ h>>16
}

// lane makes the transactions of one key take turns, so that n is their commit order.
type lane struct {
	sync.Mutex
	next int
}

type producer struct {
	ledger    *ledger
	outbox    outbox
	pool      *pgxpool.Pool
	lanes     []lane
	padding   string
	producers int
	rollback  float64
	finished  chan produced
}

type produced struct {
	Name       string  `json:"name"`
	Seconds    float64 `json:"seconds"`
	Committed  int     `json:"committed"`
	RolledBack int     `json:"rolled_back"`
	Failed     int     `json:"failed"`
	// From BEGIN to the response to COMMIT, or to ROLLBACK.
	Transaction distribution `json:"transaction"`
	// How long after its planned time a transaction started.
	Lag        distribution `json:"lag"`
	CPUSeconds float64      `json:"load_cpu_seconds"`
	LastError  string       `json:"last_error,omitempty"`
}

func newProducer(l *ledger, system, url string, payload, producers int, rollback float64) (*producer, error) {
	var box outbox
	switch system {
	case "relaybox":
		box = relaybox{}
	case "namastack":
		box = namastack{}
	default:
		return nil, fmt.Errorf("unknown system %q", system)
	}
	config, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, err
	}
	config.MaxConns, config.MinConns = int32(producers), int32(producers)
	config.ConnConfig.ConnectTimeout = 3 * time.Second
	pool, err := pgxpool.NewWithConfig(context.Background(), config)
	if err != nil {
		return nil, err
	}
	if _, err := pool.Exec(context.Background(), ordersSchema); err != nil {
		return nil, err
	}
	padding := strings.Repeat("x", max(payload-len(`{"n":1000,"key":"order:1000","pad":""}`), 0))
	return &producer{
		ledger: l, outbox: box, pool: pool, lanes: make([]lane, len(l.keys)), padding: padding,
		producers: producers, rollback: rollback, finished: make(chan produced, 1),
	}, nil
}

func keyName(key int) string { return fmt.Sprintf("order:%d", key) }

func (p *producer) payload(key, n int) []byte {
	body, err := json.Marshal(map[string]any{"key": keyName(key), "n": n, "pad": p.padding})
	if err != nil {
		panic(err)
	}
	return body
}

func (p *producer) wait() produced { return <-p.finished }

// start offers transactions at a fixed rate, whether or not earlier ones are done.
func (p *producer) start(c command) {
	total := int(c.Rate * c.Seconds)
	tickets := make(chan time.Time, total)
	began := time.Now()
	cpu := cpuSeconds()
	result := produced{Name: c.Name}
	var mu sync.Mutex
	var took, lag []int64
	var wait sync.WaitGroup
	for range p.producers {
		wait.Go(func() {
			for planned := range tickets {
				late := max(time.Since(planned), 0)
				key := 1 + rand.IntN(len(p.lanes)-1)
				if rand.Float64() < c.Hot {
					key = 0
				}
				duration, outcome, err := p.transaction(c.Name, key, !c.Baseline)
				mu.Lock()
				lag = append(lag, late.Nanoseconds())
				if err == nil {
					took = append(took, duration.Nanoseconds())
				} else {
					result.LastError = describe(err)
				}
				switch {
				case err != nil:
					result.Failed++
				case outcome == committed:
					result.Committed++
				default:
					result.RolledBack++
				}
				mu.Unlock()
				if err != nil {
					time.Sleep(100 * time.Millisecond)
				}
			}
		})
	}
	go func() {
		for i := range total {
			planned := began.Add(time.Duration(float64(i) / c.Rate * float64(time.Second)))
			time.Sleep(time.Until(planned))
			tickets <- planned
		}
		close(tickets)
		wait.Wait()
		result.Seconds = time.Since(began).Seconds()
		result.Transaction, result.Lag = distribute(took), distribute(lag)
		result.CPUSeconds = cpuSeconds() - cpu
		p.finished <- result
	}()
}

func (p *producer) transaction(phase string, key int, enqueue bool) (time.Duration, state, error) {
	lane := &p.lanes[key]
	lane.Lock()
	defer lane.Unlock()
	n := lane.next + 1
	body := p.payload(key, n)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	conn, err := p.pool.Acquire(ctx)
	if err != nil {
		return 0, rolledBack, err
	}
	defer conn.Release()

	began := time.Now()
	tx, err := conn.Begin(ctx)
	if err != nil {
		return 0, rolledBack, err
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, "INSERT INTO orders (key, n) VALUES ($1, $2)", keyName(key), n); err != nil {
		return 0, rolledBack, err
	}
	var e *event
	if enqueue {
		ids, err := p.outbox.enqueue(ctx, tx, []string{keyName(key)}, [][]byte{body})
		if err != nil {
			return 0, rolledBack, err
		}
		e = p.ledger.add(ids[0], key, n, phase)
	} else {
		e = &event{} // Never delivered, so the ledger need not know about it.
	}
	if rand.Float64() < p.rollback {
		err := tx.Rollback(ctx)
		took := time.Since(began)
		if enqueue {
			p.ledger.settle(e, rolledBack, 0)
		}
		return took, rolledBack, err
	}
	err = tx.Commit(ctx)
	took, at := time.Since(began), now()
	outcome := commitOutcome(err)
	if outcome != rolledBack {
		lane.next = n
	}
	if enqueue {
		p.ledger.settle(e, outcome, at)
	}
	return took, outcome, err
}

// commitOutcome tells a refused COMMIT from one whose answer never came.
func commitOutcome(err error) state {
	if err == nil {
		return committed
	}
	var refused *pgconn.PgError
	if errors.As(err, &refused) && !strings.HasPrefix(refused.Code, "57") && !strings.HasPrefix(refused.Code, "08") {
		return rolledBack
	}
	return unknown
}

// describe leaves out the detail, which can hold a payload, and the connection string.
func describe(err error) string {
	var refused *pgconn.PgError
	if errors.As(err, &refused) {
		return fmt.Sprintf("%s (SQLSTATE %s)", refused.Message, refused.Code)
	}
	return fmt.Sprintf("%T", err)
}

// prefill commits count events in big transactions, for measuring how fast they drain.
func (p *producer) prefill(phase string, count int) (produced, error) {
	began := time.Now()
	ctx := context.Background()
	next := 1
	for done := 0; done < count; {
		size := min(prefillBatch, count-done)
		keys, ns := make([]string, size), make([]int32, size)
		numbers := make([]int, size)
		payloads := make([][]byte, size)
		for i := range size {
			key := next
			next = next%(len(p.lanes)-1) + 1
			p.lanes[key].next++
			numbers[i], ns[i], keys[i] = key, int32(p.lanes[key].next), keyName(key)
			payloads[i] = p.payload(key, p.lanes[key].next)
		}
		tx, err := p.pool.Begin(ctx)
		if err != nil {
			return produced{}, err
		}
		if _, err := tx.Exec(ctx, "INSERT INTO orders (key, n) SELECT * FROM unnest($1::text[], $2::int[])", keys, ns); err != nil {
			return produced{}, err
		}
		ids, err := p.outbox.enqueue(ctx, tx, keys, payloads)
		if err != nil {
			return produced{}, err
		}
		events := make([]*event, size)
		for i, id := range ids {
			events[i] = p.ledger.add(id, numbers[i], int(ns[i]), phase)
		}
		if err := tx.Commit(ctx); err != nil {
			return produced{}, err
		}
		at := now()
		for _, e := range events {
			p.ledger.settle(e, committed, at)
		}
		done += size
	}
	return produced{Name: phase, Seconds: time.Since(began).Seconds(), Committed: count}, nil
}
