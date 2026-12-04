// Package api exposes the HTTP interface: publish events and read vehicle state.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/ashaz-ahmad/fleet-events/internal/broker"
	"github.com/ashaz-ahmad/fleet-events/internal/events"
	"github.com/ashaz-ahmad/fleet-events/internal/fleet"
	"github.com/ashaz-ahmad/fleet-events/internal/processor"
)

const (
	maxBody        = 1 << 20 // 1 MiB
	publishTimeout = 5 * time.Second
)

// StatsSource reports processor counters.
type StatsSource interface{ Stats() processor.Snapshot }

// Server wires the HTTP handlers to the producer and the vehicle store.
type Server struct {
	Producer broker.Producer
	Topic    string
	Store    *fleet.Store
	Stats    StatsSource
	Log      *slog.Logger
	Now      func() time.Time
}

// Handler returns the routed handler.
func (s *Server) Handler() http.Handler {
	if s.Now == nil {
		s.Now = time.Now
	}
	if s.Log == nil {
		s.Log = slog.Default()
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /events", s.postEvent)
	mux.HandleFunc("GET /vehicles", s.listVehicles)
	mux.HandleFunc("GET /vehicles/{id}", s.getVehicle)
	mux.HandleFunc("GET /stats", s.stats)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	return mux
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

// postEvent validates an event and publishes it keyed by vehicle ID. It answers 202 because
// the event is queued, not yet applied: state changes when the consumer processes it.
func (s *Server) postEvent(w http.ResponseWriter, r *http.Request) {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody))
	dec.DisallowUnknownFields()
	var ev events.Event
	if err := dec.Decode(&ev); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		writeErr(w, http.StatusBadRequest, "body must contain a single JSON object")
		return
	}
	if ev.ID == "" {
		ev.ID = events.NewID()
	}
	if ev.Timestamp.IsZero() {
		ev.Timestamp = s.Now().UTC()
	}
	if err := ev.Validate(); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	body, err := json.Marshal(ev)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "could not encode event")
		return
	}
	// Bound the publish so a broker outage answers 503 promptly instead of holding the request.
	ctx, cancel := context.WithTimeout(r.Context(), publishTimeout)
	defer cancel()
	err = s.Producer.Publish(ctx, broker.Message{Topic: s.Topic, Key: []byte(ev.VehicleID), Value: body})
	if err != nil {
		s.Log.Error("publish failed", "event_id", ev.ID, "err", err)
		writeErr(w, http.StatusServiceUnavailable, "event queue unavailable")
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]string{"id": ev.ID, "status": "queued"})
}

func (s *Server) listVehicles(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.Store.List())
}

func (s *Server) getVehicle(w http.ResponseWriter, r *http.Request) {
	v, ok := s.Store.Get(r.PathValue("id"))
	if !ok {
		writeErr(w, http.StatusNotFound, "vehicle not found")
		return
	}
	writeJSON(w, http.StatusOK, v)
}

func (s *Server) stats(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.Stats.Stats())
}
