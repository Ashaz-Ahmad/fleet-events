// Package processor consumes fleet events, applies them to the store, and dead-letters failures.
package processor

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/ashaz-ahmad/fleet-events/internal/broker"
	"github.com/ashaz-ahmad/fleet-events/internal/events"
	"github.com/ashaz-ahmad/fleet-events/internal/fleet"
)

// Applier applies a decoded event. fleet.Store implements it.
type Applier interface {
	Apply(events.Event) (fleet.Result, error)
}

// Config controls retry and dead-letter behaviour.
type Config struct {
	DLQTopic    string
	MaxAttempts int           // total tries for transient errors (minimum 1)
	BaseBackoff time.Duration // doubled after each failed attempt
}

// Snapshot is a point-in-time copy of the counters.
type Snapshot struct {
	Processed    int64 `json:"processed"`
	Duplicates   int64 `json:"duplicates"`
	Retries      int64 `json:"retries"`
	DeadLettered int64 `json:"dead_lettered"`
}

// Processor handles messages from the events topic.
type Processor struct {
	applier Applier
	dlq     broker.Producer
	cfg     Config
	log     *slog.Logger

	processed, duplicates, retries, deadLettered atomic.Int64
}

// New creates a Processor.
func New(a Applier, dlq broker.Producer, cfg Config, log *slog.Logger) *Processor {
	if cfg.MaxAttempts < 1 {
		cfg.MaxAttempts = 1
	}
	if log == nil {
		log = slog.Default()
	}
	return &Processor{applier: a, dlq: dlq, cfg: cfg, log: log}
}

// Stats returns the current counters.
func (p *Processor) Stats() Snapshot {
	return Snapshot{
		Processed:    p.processed.Load(),
		Duplicates:   p.duplicates.Load(),
		Retries:      p.retries.Load(),
		DeadLettered: p.deadLettered.Load(),
	}
}

type deadLetter struct {
	Reason     string    `json:"reason"`
	Attempts   int       `json:"attempts"`
	Key        string    `json:"key"`
	Original   string    `json:"original"`
	Partition  int       `json:"partition"`
	Offset     int64     `json:"offset"`
	FailedAt   time.Time `json:"failed_at"`
	SourceName string    `json:"source_topic"`
}

// Handle processes one message. It returns nil once the message is fully dealt with
// (applied, ignored as a duplicate, or dead-lettered). It returns an error only when the
// message could not be dead-lettered or ctx ended, so the broker redelivers it.
func (p *Processor) Handle(ctx context.Context, msg broker.Message) error {
	var ev events.Event
	if err := json.Unmarshal(msg.Value, &ev); err != nil {
		return p.toDLQ(ctx, msg, "malformed JSON: "+err.Error(), 1)
	}
	if err := ev.Validate(); err != nil {
		return p.toDLQ(ctx, msg, "invalid event: "+err.Error(), 1)
	}

	backoff := p.cfg.BaseBackoff
	var lastErr error
	for attempt := 1; attempt <= p.cfg.MaxAttempts; attempt++ {
		res, err := p.applier.Apply(ev)
		switch {
		case err == nil && res == fleet.Duplicate:
			p.duplicates.Add(1)
			return nil
		case err == nil:
			p.processed.Add(1)
			return nil
		case fleet.IsPermanent(err):
			return p.toDLQ(ctx, msg, err.Error(), attempt)
		}
		lastErr = err
		if attempt == p.cfg.MaxAttempts {
			break
		}
		p.retries.Add(1)
		p.log.Warn("transient failure, retrying", "event_id", ev.ID, "attempt", attempt, "err", err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		backoff *= 2
	}
	return p.toDLQ(ctx, msg, "retries exhausted: "+lastErr.Error(), p.cfg.MaxAttempts)
}

func (p *Processor) toDLQ(ctx context.Context, msg broker.Message, reason string, attempts int) error {
	if p.dlq == nil || p.cfg.DLQTopic == "" {
		return errors.New("no dead-letter topic configured: " + reason)
	}
	body, err := json.Marshal(deadLetter{
		Reason: reason, Attempts: attempts, Key: string(msg.Key), Original: string(msg.Value),
		Partition: msg.Partition, Offset: msg.Offset, FailedAt: time.Now().UTC(), SourceName: msg.Topic,
	})
	if err != nil {
		return err
	}
	if err := p.dlq.Publish(ctx, broker.Message{Topic: p.cfg.DLQTopic, Key: msg.Key, Value: body}); err != nil {
		return err
	}
	p.deadLettered.Add(1)
	p.log.Error("event dead-lettered", "reason", reason, "partition", msg.Partition, "offset", msg.Offset)
	return nil
}
