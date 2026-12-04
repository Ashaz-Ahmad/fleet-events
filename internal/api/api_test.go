package api_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ashaz-ahmad/fleet-events/internal/api"
	"github.com/ashaz-ahmad/fleet-events/internal/broker"
	"github.com/ashaz-ahmad/fleet-events/internal/fleet"
	"github.com/ashaz-ahmad/fleet-events/internal/processor"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

type harness struct {
	ts    *httptest.Server
	store *fleet.Store
	proc  *processor.Processor
	mem   *broker.Memory
}

func start(t *testing.T) *harness {
	t.Helper()
	mem := broker.NewMemory(4)
	store := fleet.NewStore(1000)
	proc := processor.New(store, mem, processor.Config{DLQTopic: "dlq", MaxAttempts: 3, BaseBackoff: time.Millisecond}, quiet)

	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); _ = mem.Consumer("fleet.events").Run(ctx, proc.Handle) }()

	srv := &api.Server{Producer: mem, Topic: "fleet.events", Store: store, Stats: proc, Log: quiet}
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(func() { ts.Close(); cancel(); wg.Wait() })
	return &harness{ts: ts, store: store, proc: proc, mem: mem}
}

func (h *harness) post(t *testing.T, body string) *http.Response {
	t.Helper()
	resp, err := http.Post(h.ts.URL+"/events", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

func eventually(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("condition not met in time")
}

func TestEndToEndRideThroughQueue(t *testing.T) {
	h := start(t)
	for _, body := range []string{
		`{"type":"VEHICLE_READY","vehicle_id":"car-7"}`,
		`{"type":"RIDE_ASSIGNED","vehicle_id":"car-7","ride_id":"r1"}`,
		`{"type":"RIDE_STARTED","vehicle_id":"car-7","ride_id":"r1"}`,
		`{"type":"RIDE_COMPLETED","vehicle_id":"car-7","ride_id":"r1"}`,
	} {
		if resp := h.post(t, body); resp.StatusCode != http.StatusAccepted {
			t.Fatalf("POST %s -> %d", body, resp.StatusCode)
		}
	}

	// The API answers 202 before processing, so wait for the consumer to catch up.
	eventually(t, func() bool { v, ok := h.store.Get("car-7"); return ok && v.RidesCompleted == 1 })

	resp, err := http.Get(h.ts.URL + "/vehicles/car-7")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var v fleet.Vehicle
	_ = json.NewDecoder(resp.Body).Decode(&v)
	if resp.StatusCode != 200 || v.State != fleet.Idle || v.RidesCompleted != 1 {
		t.Fatalf("status=%d vehicle=%+v", resp.StatusCode, v)
	}
}

func TestInvalidRequestsAreRejected(t *testing.T) {
	h := start(t)
	cases := map[string]string{
		"not json":      `nope`,
		"unknown field": `{"type":"VEHICLE_READY","vehicle_id":"c","extra":1}`,
		"bad type":      `{"type":"FLY","vehicle_id":"c"}`,
		"missing ride":  `{"type":"RIDE_ASSIGNED","vehicle_id":"c"}`,
		"two objects":   `{"type":"VEHICLE_READY","vehicle_id":"c"}{"type":"VEHICLE_READY","vehicle_id":"c"}`,
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			if resp := h.post(t, body); resp.StatusCode != http.StatusBadRequest {
				t.Fatalf("got %d, want 400", resp.StatusCode)
			}
		})
	}
}

func TestBadTransitionIsDeadLettered(t *testing.T) {
	h := start(t)
	var mu sync.Mutex
	var dlq []broker.Message
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go h.mem.Consumer("dlq").Run(ctx, func(_ context.Context, m broker.Message) error {
		mu.Lock()
		defer mu.Unlock()
		dlq = append(dlq, m)
		return nil
	})

	// Valid shape, but the vehicle was never brought online.
	if resp := h.post(t, `{"type":"RIDE_ASSIGNED","vehicle_id":"ghost","ride_id":"r1"}`); resp.StatusCode != http.StatusAccepted {
		t.Fatalf("got %d", resp.StatusCode)
	}
	eventually(t, func() bool { mu.Lock(); defer mu.Unlock(); return len(dlq) == 1 })
	if s := h.proc.Stats(); s.DeadLettered != 1 || s.Processed != 0 {
		t.Fatalf("stats %+v", s)
	}
	if _, ok := h.store.Get("ghost"); ok {
		t.Fatal("dead-lettered event must not create state")
	}
}

func TestDuplicateSubmissionIsIdempotent(t *testing.T) {
	h := start(t)
	body := `{"id":"evt-1","type":"VEHICLE_READY","vehicle_id":"car-1"}`
	h.post(t, body)
	h.post(t, body)
	eventually(t, func() bool { s := h.proc.Stats(); return s.Processed == 1 && s.Duplicates == 1 })
}

func TestUnknownVehicleIs404AndHealthzWorks(t *testing.T) {
	h := start(t)
	resp, _ := http.Get(h.ts.URL + "/vehicles/none")
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("got %d", resp.StatusCode)
	}
	resp, _ = http.Get(h.ts.URL + "/healthz")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("healthz got %d", resp.StatusCode)
	}
}

type failingProducer struct{}

func (failingProducer) Publish(context.Context, broker.Message) error {
	return errors.New("broker down")
}
func (failingProducer) Close() error { return nil }

func TestQueueOutageReturns503(t *testing.T) {
	store := fleet.NewStore(10)
	srv := &api.Server{Producer: failingProducer{}, Topic: "t", Store: store, Stats: processor.New(store, nil, processor.Config{}, quiet), Log: quiet}
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()
	resp, err := http.Post(ts.URL+"/events", "application/json", strings.NewReader(`{"type":"VEHICLE_READY","vehicle_id":"c"}`))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("got %d, want 503", resp.StatusCode)
	}
}
