// Package events defines the fleet event schema shared by the API and the processor.
package events

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"time"
)

// Type identifies what happened to a vehicle.
type Type string

const (
	VehicleReady    Type = "VEHICLE_READY"
	RideAssigned    Type = "RIDE_ASSIGNED"
	RideStarted     Type = "RIDE_STARTED"
	RideCompleted   Type = "RIDE_COMPLETED"
	ChargeStarted   Type = "CHARGE_STARTED"
	ChargeCompleted Type = "CHARGE_COMPLETED"
	FaultReported   Type = "FAULT_REPORTED"
)

var validTypes = map[Type]bool{
	VehicleReady: true, RideAssigned: true, RideStarted: true, RideCompleted: true,
	ChargeStarted: true, ChargeCompleted: true, FaultReported: true,
}

var vehicleIDPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// Event is a single vehicle event. Events for one vehicle must be applied in order,
// so producers key messages by VehicleID.
type Event struct {
	ID        string    `json:"id"`
	Type      Type      `json:"type"`
	VehicleID string    `json:"vehicle_id"`
	Timestamp time.Time `json:"timestamp"`
	RideID    string    `json:"ride_id,omitempty"`
}

// NeedsRide reports whether the event type must carry a ride ID.
func (t Type) NeedsRide() bool {
	return t == RideAssigned || t == RideStarted || t == RideCompleted
}

// Validate checks the event is well formed. It does not check state transitions.
func (e Event) Validate() error {
	if e.ID == "" {
		return errors.New("id is required")
	}
	if !validTypes[e.Type] {
		return fmt.Errorf("unknown event type %q", e.Type)
	}
	if !vehicleIDPattern.MatchString(e.VehicleID) {
		return errors.New("vehicle_id must be 1-64 characters of letters, digits, '_' or '-'")
	}
	if e.Type.NeedsRide() && e.RideID == "" {
		return fmt.Errorf("ride_id is required for %s", e.Type)
	}
	if e.Timestamp.IsZero() {
		return errors.New("timestamp is required")
	}
	return nil
}

// NewID returns a random 128-bit hex identifier.
func NewID() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		panic(err) // crypto/rand failing is unrecoverable
	}
	return hex.EncodeToString(b)
}
