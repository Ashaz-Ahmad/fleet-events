// Command fleetd runs the fleet event service: an HTTP API that queues vehicle events and a
// consumer that applies them to in-memory vehicle state.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/ashaz-ahmad/fleet-events/internal/api"
	"github.com/ashaz-ahmad/fleet-events/internal/broker"
	"github.com/ashaz-ahmad/fleet-events/internal/fleet"
	"github.com/ashaz-ahmad/fleet-events/internal/processor"
)

const (
	eventsTopic = "fleet.events"
	dlqTopic    = "fleet.events.dlq"
)

// transport bundles the producer and a consumer factory for the chosen broker.
type transport struct {
	producer broker.Producer
	consumer func(topic string) (broker.Consumer, error)
	name     string
}

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func main() {
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))

	tr, err := newTransport()
	if err != nil {
		log.Error("broker setup failed", "err", err)
		os.Exit(1)
	}
	defer tr.producer.Close()

	store := fleet.NewStore(100_000)
	proc := processor.New(store, tr.producer, processor.Config{
		DLQTopic:    dlqTopic,
		MaxAttempts: 3,
		BaseBackoff: 100 * time.Millisecond,
	}, log)

	consumer, err := tr.consumer(eventsTopic)
	if err != nil {
		log.Error("consumer setup failed", "err", err)
		os.Exit(1)
	}
	defer consumer.Close()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		if err := consumer.Run(ctx, proc.Handle); err != nil && !errors.Is(err, context.Canceled) {
			log.Error("consumer stopped", "err", err)
			stop()
		}
	}()

	srv := &http.Server{
		Addr:              env("ADDR", ":8080"),
		Handler:           (&api.Server{Producer: tr.producer, Topic: eventsTopic, Store: store, Stats: proc, Log: log}).Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()

	log.Info("fleetd listening", "addr", srv.Addr, "broker", tr.name)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Error("http server failed", "err", err)
		os.Exit(1)
	}
}
