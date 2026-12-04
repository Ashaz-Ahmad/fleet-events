//go:build kafka

// Package integration runs the service wiring against a real Kafka broker.
// Run with: go test -tags kafka -race -count=1 ./internal/integration/...
package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"

	"github.com/ashaz-ahmad/fleet-events/internal/api"
	"github.com/ashaz-ahmad/fleet-events/internal/broker"
	"github.com/ashaz-ahmad/fleet-events/internal/fleet"
	"github.com/ashaz-ahmad/fleet-events/internal/processor"
)

func TestKafkaHappyPathAndDeadLetter(t *testing.T) {
	brokers := strings.Split(os.Getenv("KAFKA_BROKERS"), ",")
	if brokers[0] == "" {
		brokers = []string{"localhost:9092"}
	}
	conn, err := net.DialTimeout("tcp", brokers[0], 2*time.Second)
	if err != nil {
		if os.Getenv("CI") != "" { // a skip in CI would be a silent false pass
			t.Fatalf("kafka unreachable at %s: %v", brokers[0], err)
		}
		t.Skipf("kafka unreachable at %s: %v", brokers[0], err)
	}
	conn.Close()

	// Unique topics and group per run, so reruns never see earlier messages or offsets.
	run := fmt.Sprintf("it-%d", time.Now().UnixNano())
	topic, dlqTopic, group := run+".events", run+".dlq", run+"-group"

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	if err := broker.EnsureKafkaTopics(ctx, brokers, topic, dlqTopic); err != nil {
		t.Fatalf("create topics: %v", err)
	}
	t.Cleanup(func() {
		_, _ = (&kafka.Client{Addr: kafka.TCP(brokers...)}).DeleteTopics(context.Background(),
			&kafka.DeleteTopicsRequest{Topics: []string{topic, dlqTopic}})
	})

	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	producer := broker.NewKafkaProducer(brokers)
	defer producer.Close()
	store := fleet.NewStore(1000)
	proc := processor.New(store, producer, processor.Config{DLQTopic: dlqTopic, MaxAttempts: 3, BaseBackoff: 10 * time.Millisecond}, quiet)
	consumer := broker.NewKafkaConsumer(brokers, group, topic)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); _ = consumer.Run(ctx, proc.Handle) }()
	ts := httptest.NewServer((&api.Server{Producer: producer, Topic: topic, Store: store, Stats: proc, Log: quiet}).Handler())
	defer func() { ts.Close(); cancel(); wg.Wait(); consumer.Close() }()

	post := func(body string) {
		t.Helper()
		resp, err := http.Post(ts.URL+"/events", "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusAccepted {
			t.Fatalf("POST %s: got %d, want 202", body, resp.StatusCode)
		}
	}
	waitFor := func(what string, cond func() bool) {
		t.Helper()
		for deadline := time.Now().Add(45 * time.Second); !cond(); time.Sleep(100 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for %s; stats %+v", what, proc.Stats())
			}
		}
	}

	// Step 5: happy path.
	post(`{"type":"VEHICLE_READY","vehicle_id":"car-1"}`)
	post(`{"type":"RIDE_ASSIGNED","vehicle_id":"car-1","ride_id":"r1"}`)
	post(`{"type":"RIDE_STARTED","vehicle_id":"car-1","ride_id":"r1"}`)
	post(`{"type":"RIDE_COMPLETED","vehicle_id":"car-1","ride_id":"r1"}`)
	waitFor("4 processed", func() bool { return proc.Stats().Processed == 4 })
	v, ok := store.Get("car-1")
	if !ok || v.State != fleet.State("IDLE") || v.RidesCompleted != 1 {
		t.Fatalf("car-1 = %+v (found %v), want IDLE with 1 ride completed", v, ok)
	}

	// Step 6: an event for a vehicle that was never brought online is dead-lettered.
	post(`{"type":"RIDE_ASSIGNED","vehicle_id":"ghost","ride_id":"g1"}`)
	waitFor("1 dead-lettered", func() bool { return proc.Stats().DeadLettered == 1 })

	r := kafka.NewReader(kafka.ReaderConfig{Brokers: brokers, GroupID: group + "-dlq", Topic: dlqTopic, StartOffset: kafka.FirstOffset})
	defer r.Close()
	m, err := r.ReadMessage(ctx)
	if err != nil {
		t.Fatalf("read dlq: %v", err)
	}
	var dl struct {
		Reason   string `json:"reason"`
		Original string `json:"original"`
	}
	if err := json.Unmarshal(m.Value, &dl); err != nil {
		t.Fatalf("dlq payload %s: %v", m.Value, err)
	}
	if string(m.Key) != "ghost" || !strings.Contains(dl.Reason, "ghost") || !strings.Contains(dl.Original, `"vehicle_id":"ghost"`) {
		t.Fatalf("unexpected dead letter: key=%s payload=%s", m.Key, m.Value)
	}
	if s := proc.Stats(); s.Processed != 4 || s.DeadLettered != 1 {
		t.Fatalf("stats = %+v, want processed 4, dead_lettered 1", s)
	}
}
