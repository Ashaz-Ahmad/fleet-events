//go:build kafka

package main

import (
	"context"
	"strings"
	"time"

	"github.com/ashaz-ahmad/fleet-events/internal/broker"
)

// newTransport connects to Apache Kafka. Configure with KAFKA_BROKERS (default localhost:9092)
// and KAFKA_GROUP (default fleetd).
func newTransport() (transport, error) {
	brokers := strings.Split(env("KAFKA_BROKERS", "localhost:9092"), ",")
	group := env("KAFKA_GROUP", "fleetd")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := broker.EnsureKafkaTopics(ctx, brokers, eventsTopic, dlqTopic); err != nil {
		return transport{}, err
	}
	return transport{
		producer: broker.NewKafkaProducer(brokers),
		consumer: func(topic string) (broker.Consumer, error) {
			return broker.NewKafkaConsumer(brokers, group, topic), nil
		},
		name: "kafka " + strings.Join(brokers, ","),
	}, nil
}
