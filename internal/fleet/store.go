// Package fleet holds vehicle state and applies events to it.
package fleet

import (
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/ashaz-ahmad/fleet-events/internal/events"
)

// State is a vehicle's operational state.
type State string

const (
	Idle     State = "IDLE"
	Assigned State = "ASSIGNED"
	OnTrip   State = "ON_TRIP"
	Charging State = "CHARGING"
	Faulted  State = "FAULTED"
)

// Vehicle is a snapshot of one vehicle.
type Vehicle struct {
	ID             string    `json:"id"`
	State          State     `json:"state"`
	RideID         string    `json:"ride_id,omitempty"`
	RidesCompleted int       `json:"rides_completed"`
	LastEventID    string    `json:"last_event_id"`
	UpdatedAt      time.Time `json:"updated_at"`
}

// Result says what Apply did with an event.
type Result int

const (
	Applied Result = iota
	Duplicate
)

// ErrInvalidTransition is returned when an event is not allowed in the vehicle's current state.
var ErrInvalidTransition = errors.New("invalid state transition")

// PermanentError marks a failure that retrying cannot fix, so the event should be dead-lettered.
type PermanentError struct{ Err error }

func (e *PermanentError) Error() string { return e.Err.Error() }
func (e *PermanentError) Unwrap() error { return e.Err }

// IsPermanent reports whether err is, or wraps, a PermanentError.
func IsPermanent(err error) bool {
	var pe *PermanentError
	return errors.As(err, &pe)
}

// Store is a concurrency-safe in-memory vehicle store.
// Apply is idempotent: Kafka delivers at least once, so the same event ID may arrive twice.
type Store struct {
	mu        sync.RWMutex
	vehicles  map[string]*Vehicle
	seen      map[string]struct{}
	seenOrder []string
	maxSeen   int
}

// NewStore creates a store that remembers up to maxSeen event IDs for deduplication.
func NewStore(maxSeen int) *Store {
	if maxSeen < 1 {
		maxSeen = 1
	}
	return &Store{
		vehicles: make(map[string]*Vehicle),
		seen:     make(map[string]struct{}),
		maxSeen:  maxSeen,
	}
}

func invalid(e events.Event, from State) error {
	return &PermanentError{Err: fmt.Errorf("%w: %s not allowed while vehicle %s is %s",
		ErrInvalidTransition, e.Type, e.VehicleID, from)}
}

// Apply applies one event. Duplicates are ignored. Invalid transitions return a PermanentError.
func (s *Store) Apply(e events.Event) (Result, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, dup := s.seen[e.ID]; dup {
		return Duplicate, nil
	}

	v, exists := s.vehicles[e.VehicleID]
	if !exists {
		// A vehicle can only be created by coming online or by reporting a fault.
		if e.Type != events.VehicleReady && e.Type != events.FaultReported {
			return Applied, &PermanentError{Err: fmt.Errorf("%w: %s for unknown vehicle %s",
				ErrInvalidTransition, e.Type, e.VehicleID)}
		}
		v = &Vehicle{ID: e.VehicleID}
	}

	switch e.Type {
	case events.VehicleReady:
		if exists && v.State != Charging && v.State != Faulted && v.State != Idle {
			return Applied, invalid(e, v.State)
		}
		v.State, v.RideID = Idle, ""
	case events.RideAssigned:
		if v.State != Idle {
			return Applied, invalid(e, v.State)
		}
		v.State, v.RideID = Assigned, e.RideID
	case events.RideStarted:
		if v.State != Assigned || v.RideID != e.RideID {
			return Applied, invalid(e, v.State)
		}
		v.State = OnTrip
	case events.RideCompleted:
		if v.State != OnTrip || v.RideID != e.RideID {
			return Applied, invalid(e, v.State)
		}
		v.State, v.RideID = Idle, ""
		v.RidesCompleted++
	case events.ChargeStarted:
		if v.State != Idle {
			return Applied, invalid(e, v.State)
		}
		v.State = Charging
	case events.ChargeCompleted:
		if v.State != Charging {
			return Applied, invalid(e, v.State)
		}
		v.State = Idle
	case events.FaultReported:
		v.State, v.RideID = Faulted, ""
	default:
		return Applied, &PermanentError{Err: fmt.Errorf("unknown event type %q", e.Type)}
	}

	v.LastEventID, v.UpdatedAt = e.ID, e.Timestamp
	s.vehicles[v.ID] = v
	s.remember(e.ID)
	return Applied, nil
}

// remember records an event ID, evicting the oldest once the cap is reached. Caller holds s.mu.
func (s *Store) remember(id string) {
	s.seen[id] = struct{}{}
	s.seenOrder = append(s.seenOrder, id)
	if len(s.seenOrder) > s.maxSeen {
		oldest := s.seenOrder[0]
		s.seenOrder = s.seenOrder[1:]
		delete(s.seen, oldest)
	}
}

// Get returns a copy of one vehicle.
func (s *Store) Get(id string) (Vehicle, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.vehicles[id]
	if !ok {
		return Vehicle{}, false
	}
	return *v, true
}

// List returns copies of all vehicles sorted by ID.
func (s *Store) List() []Vehicle {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]Vehicle, 0, len(s.vehicles))
	for _, v := range s.vehicles {
		out = append(out, *v)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}
