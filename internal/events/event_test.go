package events

import (
	"strings"
	"testing"
	"time"
)

func TestValidate(t *testing.T) {
	ok := Event{ID: "1", Type: RideAssigned, VehicleID: "car-1", RideID: "r1", Timestamp: time.Now()}
	if err := ok.Validate(); err != nil {
		t.Fatalf("valid event rejected: %v", err)
	}

	cases := map[string]func(Event) Event{
		"missing id":          func(e Event) Event { e.ID = ""; return e },
		"unknown type":        func(e Event) Event { e.Type = "TELEPORT"; return e },
		"bad vehicle chars":   func(e Event) Event { e.VehicleID = "car 1/../x"; return e },
		"vehicle id too long": func(e Event) Event { e.VehicleID = strings.Repeat("a", 65); return e },
		"missing ride id":     func(e Event) Event { e.RideID = ""; return e },
		"missing timestamp":   func(e Event) Event { e.Timestamp = time.Time{}; return e },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			if err := mutate(ok).Validate(); err == nil {
				t.Fatal("expected a validation error")
			}
		})
	}
}

func TestRideNotRequiredForChargeEvents(t *testing.T) {
	e := Event{ID: "1", Type: ChargeStarted, VehicleID: "car-1", Timestamp: time.Now()}
	if err := e.Validate(); err != nil {
		t.Fatalf("charge event should not need a ride: %v", err)
	}
}

func TestNewIDUnique(t *testing.T) {
	a, b := NewID(), NewID()
	if a == b || len(a) != 32 {
		t.Fatalf("bad ids: %q %q", a, b)
	}
}
