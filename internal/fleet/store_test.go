package fleet

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/ashaz-ahmad/fleet-events/internal/events"
)

func ev(id string, t events.Type, vehicle, ride string) events.Event {
	return events.Event{ID: id, Type: t, VehicleID: vehicle, RideID: ride, Timestamp: time.Unix(1700000000, 0).UTC()}
}

func mustApply(t *testing.T, s *Store, e events.Event) {
	t.Helper()
	if _, err := s.Apply(e); err != nil {
		t.Fatalf("Apply(%s %s): %v", e.ID, e.Type, err)
	}
}

func TestFullRideLifecycle(t *testing.T) {
	s := NewStore(100)
	mustApply(t, s, ev("1", events.VehicleReady, "car-1", ""))
	mustApply(t, s, ev("2", events.RideAssigned, "car-1", "r1"))
	mustApply(t, s, ev("3", events.RideStarted, "car-1", "r1"))
	mustApply(t, s, ev("4", events.RideCompleted, "car-1", "r1"))

	v, ok := s.Get("car-1")
	if !ok || v.State != Idle || v.RidesCompleted != 1 || v.RideID != "" || v.LastEventID != "4" {
		t.Fatalf("unexpected vehicle: %+v ok=%v", v, ok)
	}
}

func TestDuplicateEventIsIgnored(t *testing.T) {
	s := NewStore(100)
	mustApply(t, s, ev("1", events.VehicleReady, "car-1", ""))
	mustApply(t, s, ev("2", events.RideAssigned, "car-1", "r1"))

	// Redelivery of event 2 must not be treated as an invalid transition.
	res, err := s.Apply(ev("2", events.RideAssigned, "car-1", "r1"))
	if err != nil || res != Duplicate {
		t.Fatalf("got res=%v err=%v, want Duplicate and nil", res, err)
	}
	if v, _ := s.Get("car-1"); v.State != Assigned {
		t.Fatalf("state changed by duplicate: %s", v.State)
	}
}

func TestInvalidTransitionsArePermanent(t *testing.T) {
	cases := []struct {
		name  string
		setup []events.Event
		bad   events.Event
	}{
		{"unknown vehicle", nil, ev("x", events.RideAssigned, "ghost", "r1")},
		{"assign while charging", []events.Event{ev("1", events.VehicleReady, "c", ""), ev("2", events.ChargeStarted, "c", "")}, ev("3", events.RideAssigned, "c", "r1")},
		{"start without assignment", []events.Event{ev("1", events.VehicleReady, "c", "")}, ev("2", events.RideStarted, "c", "r1")},
		{"complete wrong ride", []events.Event{ev("1", events.VehicleReady, "c", ""), ev("2", events.RideAssigned, "c", "r1"), ev("3", events.RideStarted, "c", "r1")}, ev("4", events.RideCompleted, "c", "r2")},
		{"charge complete while idle", []events.Event{ev("1", events.VehicleReady, "c", "")}, ev("2", events.ChargeCompleted, "c", "")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := NewStore(100)
			for _, e := range tc.setup {
				mustApply(t, s, e)
			}
			_, err := s.Apply(tc.bad)
			if !errors.Is(err, ErrInvalidTransition) || !IsPermanent(err) {
				t.Fatalf("got %v, want permanent ErrInvalidTransition", err)
			}
		})
	}
}

func TestFaultRecovery(t *testing.T) {
	s := NewStore(100)
	mustApply(t, s, ev("1", events.VehicleReady, "c", ""))
	mustApply(t, s, ev("2", events.RideAssigned, "c", "r1"))
	mustApply(t, s, ev("3", events.FaultReported, "c", ""))
	if v, _ := s.Get("c"); v.State != Faulted || v.RideID != "" {
		t.Fatalf("fault did not clear ride: %+v", v)
	}
	mustApply(t, s, ev("4", events.VehicleReady, "c", ""))
	if v, _ := s.Get("c"); v.State != Idle {
		t.Fatalf("vehicle did not recover: %+v", v)
	}
}

func TestDedupWindowEvictsOldest(t *testing.T) {
	s := NewStore(2)
	mustApply(t, s, ev("a", events.VehicleReady, "c", ""))
	mustApply(t, s, ev("b", events.ChargeStarted, "c", ""))
	mustApply(t, s, ev("c", events.ChargeCompleted, "c", "")) // evicts "a"
	if len(s.seen) != 2 {
		t.Fatalf("seen size = %d, want 2", len(s.seen))
	}
	if _, ok := s.seen["a"]; ok {
		t.Fatal("oldest ID was not evicted")
	}
}

func TestListIsSortedAndConcurrentSafe(t *testing.T) {
	s := NewStore(10_000)
	done := make(chan struct{})
	for g := 0; g < 8; g++ {
		go func(g int) {
			defer func() { done <- struct{}{} }()
			id := fmt.Sprintf("car-%d", g)
			_, _ = s.Apply(ev(id+"-ready", events.VehicleReady, id, ""))
			for i := 0; i < 200; i++ {
				_, _ = s.Apply(ev(fmt.Sprintf("%s-%d-c", id, i), events.ChargeStarted, id, ""))
				_, _ = s.Apply(ev(fmt.Sprintf("%s-%d-d", id, i), events.ChargeCompleted, id, ""))
				_ = s.List()
			}
		}(g)
	}
	for g := 0; g < 8; g++ {
		<-done
	}
	list := s.List()
	if len(list) != 8 {
		t.Fatalf("got %d vehicles, want 8", len(list))
	}
	for i := 1; i < len(list); i++ {
		if list[i-1].ID >= list[i].ID {
			t.Fatalf("list not sorted: %s before %s", list[i-1].ID, list[i].ID)
		}
	}
}
