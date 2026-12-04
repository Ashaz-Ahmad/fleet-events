package processor

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/ashaz-ahmad/fleet-events/internal/broker"
	"github.com/ashaz-ahmad/fleet-events/internal/events"
	"github.com/ashaz-ahmad/fleet-events/internal/fleet"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

type captureProducer struct {
	mu   sync.Mutex
	msgs []broker.Message
	err  error
}

func (c *captureProducer) Publish(_ context.Context, m broker.Message) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return c.err
	}
	c.msgs = append(c.msgs, m)
	return nil
}
func (c *captureProducer) Close() error { return nil }

// flaky fails with a transient error a set number of times, then delegates to a real store.
type flaky struct {
	store    *fleet.Store
	failures int
	calls    int
}

func (f *flaky) Apply(e events.Event) (fleet.Result, error) {
	f.calls++
	if f.calls <= f.failures {
		return fleet.Applied, errors.New("store temporarily unavailable")
	}
	return f.store.Apply(e)
}

func msgFor(t *testing.T, e events.Event) broker.Message {
	t.Helper()
	b, err := json.Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	return broker.Message{Topic: "fleet.events", Key: []byte(e.VehicleID), Value: b}
}

func newEv(id string, typ events.Type, ride string) events.Event {
	return events.Event{ID: id, Type: typ, VehicleID: "car-1", RideID: ride, Timestamp: time.Now()}
}

func cfg() Config {
	return Config{DLQTopic: "dlq", MaxAttempts: 3, BaseBackoff: time.Millisecond}
}

func TestAppliesValidEvent(t *testing.T) {
	store, dlq := fleet.NewStore(10), &captureProducer{}
	p := New(store, dlq, cfg(), quiet)
	if err := p.Handle(context.Background(), msgFor(t, newEv("1", events.VehicleReady, ""))); err != nil {
		t.Fatal(err)
	}
	if v, ok := store.Get("car-1"); !ok || v.State != fleet.Idle {
		t.Fatalf("event not applied: %+v", v)
	}
	if s := p.Stats(); s.Processed != 1 || s.DeadLettered != 0 || len(dlq.msgs) != 0 {
		t.Fatalf("unexpected stats %+v, dlq=%d", s, len(dlq.msgs))
	}
}

func TestDuplicateIsCountedNotDeadLettered(t *testing.T) {
	store, dlq := fleet.NewStore(10), &captureProducer{}
	p := New(store, dlq, cfg(), quiet)
	m := msgFor(t, newEv("1", events.VehicleReady, ""))
	_ = p.Handle(context.Background(), m)
	_ = p.Handle(context.Background(), m)
	if s := p.Stats(); s.Processed != 1 || s.Duplicates != 1 || len(dlq.msgs) != 0 {
		t.Fatalf("unexpected stats %+v", s)
	}
}

func TestTransientFailureIsRetriedThenSucceeds(t *testing.T) {
	a, dlq := &flaky{store: fleet.NewStore(10), failures: 2}, &captureProducer{}
	p := New(a, dlq, cfg(), quiet)
	if err := p.Handle(context.Background(), msgFor(t, newEv("1", events.VehicleReady, ""))); err != nil {
		t.Fatal(err)
	}
	if s := p.Stats(); s.Processed != 1 || s.Retries != 2 || s.DeadLettered != 0 {
		t.Fatalf("unexpected stats %+v", s)
	}
}

func TestRetriesExhaustedGoesToDLQ(t *testing.T) {
	a, dlq := &flaky{store: fleet.NewStore(10), failures: 99}, &captureProducer{}
	p := New(a, dlq, cfg(), quiet)
	if err := p.Handle(context.Background(), msgFor(t, newEv("1", events.VehicleReady, ""))); err != nil {
		t.Fatal(err)
	}
	if a.calls != 3 {
		t.Fatalf("applier called %d times, want 3", a.calls)
	}
	if len(dlq.msgs) != 1 || dlq.msgs[0].Topic != "dlq" {
		t.Fatalf("expected one DLQ message, got %+v", dlq.msgs)
	}
	var dl deadLetter
	_ = json.Unmarshal(dlq.msgs[0].Value, &dl)
	if dl.Attempts != 3 || dl.Key != "car-1" {
		t.Fatalf("bad dead letter: %+v", dl)
	}
}

func TestPermanentErrorSkipsRetries(t *testing.T) {
	a, dlq := &flaky{store: fleet.NewStore(10)}, &captureProducer{}
	p := New(a, dlq, cfg(), quiet)
	// RIDE_ASSIGNED for an unknown vehicle can never succeed.
	if err := p.Handle(context.Background(), msgFor(t, newEv("1", events.RideAssigned, "r1"))); err != nil {
		t.Fatal(err)
	}
	if a.calls != 1 || len(dlq.msgs) != 1 || p.Stats().Retries != 0 {
		t.Fatalf("calls=%d dlq=%d stats=%+v", a.calls, len(dlq.msgs), p.Stats())
	}
}

func TestMalformedAndInvalidMessagesGoToDLQ(t *testing.T) {
	dlq := &captureProducer{}
	p := New(fleet.NewStore(10), dlq, cfg(), quiet)
	bad := broker.Message{Topic: "fleet.events", Key: []byte("k"), Value: []byte("{not json")}
	invalid := msgFor(t, events.Event{ID: "2", Type: "NOPE", VehicleID: "car-1", Timestamp: time.Now()})
	for _, m := range []broker.Message{bad, invalid} {
		if err := p.Handle(context.Background(), m); err != nil {
			t.Fatal(err)
		}
	}
	if len(dlq.msgs) != 2 || p.Stats().DeadLettered != 2 {
		t.Fatalf("dlq=%d stats=%+v", len(dlq.msgs), p.Stats())
	}
}

func TestDLQFailureReturnsErrorSoMessageIsRedelivered(t *testing.T) {
	dlq := &captureProducer{err: errors.New("dlq down")}
	p := New(fleet.NewStore(10), dlq, cfg(), quiet)
	err := p.Handle(context.Background(), broker.Message{Value: []byte("garbage")})
	if err == nil {
		t.Fatal("expected an error so the broker redelivers the message")
	}
}

func TestContextCancelStopsRetryBackoff(t *testing.T) {
	a := &flaky{store: fleet.NewStore(10), failures: 99}
	p := New(a, &captureProducer{}, Config{DLQTopic: "dlq", MaxAttempts: 5, BaseBackoff: time.Hour}, quiet)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if err := p.Handle(ctx, msgFor(t, newEv("1", events.VehicleReady, ""))); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v, want context deadline exceeded", err)
	}
}
