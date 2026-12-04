//go:build !kafka

package main

import "github.com/ashaz-ahmad/fleet-events/internal/broker"

// newTransport returns the in-memory broker. Build with -tags kafka to use Apache Kafka instead.
func newTransport() (transport, error) {
	m := broker.NewMemory(4)
	return transport{
		producer: m,
		consumer: func(topic string) (broker.Consumer, error) { return m.Consumer(topic), nil },
		name:     "memory",
	}, nil
}
