// Command load produces events, plays the handlers that receive them, and checks and
// times every single one. It is driven by one JSON command per line on stdin and answers
// each with one JSON line on stdout. One process sees both ends, so latencies come from
// one monotonic clock.
package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// now reads CLOCK_MONOTONIC, which other processes on this machine can read as well.
func now() int64 {
	var ts unix.Timespec
	if err := unix.ClockGettime(unix.CLOCK_MONOTONIC, &ts); err != nil {
		panic(err)
	}
	return ts.Nano()
}

func cpuSeconds() float64 {
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		panic(err)
	}
	return time.Duration(usage.Utime.Nano() + usage.Stime.Nano()).Seconds()
}

type command struct {
	Op      string  `json:"op"`
	Name    string  `json:"name"`
	Seconds float64 `json:"seconds"`
	Rate    float64 `json:"rate"`
	// Share of the events that go to one key.
	Hot float64 `json:"hot"`
	// Leave out the event and do only the business write.
	Baseline    bool `json:"baseline"`
	Count       int  `json:"count"`
	Status      int  `json:"status"`
	Concurrency int  `json:"concurrency"`
}

func main() {
	log.SetFlags(0)
	system := flag.String("system", "relaybox", "relaybox or namastack")
	databaseURL := flag.String("database-url", "", "database with the outbox")
	inboxURL := flag.String("inbox-url", "", "database of the handlers, default the same")
	ports := flag.String("ports", "18081", "ports of the handlers on 127.0.0.1")
	keys := flag.Int("keys", 1000, "number of keys")
	payload := flag.Int("payload", 1024, "bytes of JSON per event")
	work := flag.Duration("work", 10*time.Millisecond, "simulated work per delivery")
	producers := flag.Int("producers", 32, "producer connections")
	rollback := flag.Float64("rollback", 0.01, "share of transactions that roll back")
	flag.Parse()
	if *inboxURL == "" {
		*inboxURL = *databaseURL
	}

	ledger := newLedger(*keys)
	handlers, err := startHandlers(ledger, *inboxURL, strings.Split(*ports, ","), *work)
	if err != nil {
		log.Fatal(err)
	}
	producer, err := newProducer(ledger, *system, *databaseURL, *payload, *producers, *rollback)
	if err != nil {
		log.Fatal(err)
	}
	go ledger.sample()

	answers := json.NewEncoder(os.Stdout)
	reply := func(value any, err error) {
		if err != nil {
			value = map[string]string{"error": err.Error()}
		}
		if err := answers.Encode(value); err != nil {
			log.Fatal(err)
		}
	}
	reply("ready", nil)
	commands := bufio.NewScanner(os.Stdin)
	for commands.Scan() {
		var c command
		if err := json.Unmarshal(commands.Bytes(), &c); err != nil {
			log.Fatal(err)
		}
		switch c.Op {
		case "start": // Runs in the background, so that other commands can interfere.
			producer.start(c)
			reply("started", nil)
		case "wait":
			reply(producer.wait(), nil)
		case "prefill":
			reply(producer.prefill(c.Name, c.Count))
		case "drain":
			reply(ledger.drain(time.Duration(c.Seconds*float64(time.Second)), int64(c.Count)), nil)
		case "handlers":
			handlers.status.Store(int32(c.Status))
			reply("set", nil)
		case "calibrate":
			reply(handlers.calibrate(c.Concurrency, time.Duration(c.Seconds*float64(time.Second))))
		case "now":
			reply(map[string]any{
				"ns": now(), "cpu_seconds": cpuSeconds(),
				"committed": ledger.committedCount.Load(), "acked": ledger.ackedCount.Load(),
			}, nil)
		case "report":
			reply(ledger.report(c.Name), nil)
		case "reconcile":
			reply(ledger.reconcile(), nil)
		default:
			reply(nil, fmt.Errorf("unknown op %q", c.Op))
		}
	}
}
