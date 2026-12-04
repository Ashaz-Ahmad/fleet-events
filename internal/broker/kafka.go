//go:build kafka

package broker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"time"

	"github.com/segmentio/kafka-go"
)

type kafkaProducer struct{ w *kafka.Writer }

// NewKafkaProducer creates a producer that picks a partition with murmur2 over the message key, the
// same hash Java clients and Kafka's CLI tools use, so a vehicle's events share one partition no
// matter which client wrote them. It waits for all in-sync replicas to acknowledge each write.
func NewKafkaProducer(brokers []string) Producer {
	return &kafkaProducer{w: &kafka.Writer{
		Addr:                   kafka.TCP(brokers...),
		Balancer:               &kafka.Murmur2Balancer{},
		RequiredAcks:           kafka.RequireAll,
		AllowAutoTopicCreation: true,
		// Publish is synchronous (one message per HTTP request); the 1s default would add ~1s to every call.
		BatchTimeout: 5 * time.Millisecond,
	}}
}

func (p *kafkaProducer) Publish(ctx context.Context, msg Message) error {
	return p.w.WriteMessages(ctx, kafka.Message{Topic: msg.Topic, Key: msg.Key, Value: msg.Value})
}

func (p *kafkaProducer) Close() error { return p.w.Close() }

type kafkaConsumer struct{ r *kafka.Reader }

// NewKafkaConsumer joins a consumer group on one topic. Offsets are committed only after the
// handler succeeds, so a failed message is redelivered (at-least-once delivery).
func NewKafkaConsumer(brokers []string, group, topic string) Consumer {
	return &kafkaConsumer{r: kafka.NewReader(kafka.ReaderConfig{
		Brokers:  brokers,
		GroupID:  group,
		Topic:    topic,
		MinBytes: 1,
		MaxBytes: 10 << 20,
	})}
}

func (c *kafkaConsumer) Run(ctx context.Context, h Handler) error {
	for {
		m, err := c.r.FetchMessage(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return nil
			}
			if errors.Is(err, io.EOF) { // reader closed
				return err
			}
			// The reader reconnects on its own; a broker outage must not stop the service.
			slog.Warn("kafka fetch failed, retrying", "err", err)
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(time.Second):
			}
			continue
		}
		msg := Message{Topic: m.Topic, Key: m.Key, Value: m.Value, Partition: m.Partition, Offset: m.Offset}
		// Retry the same message until it is acknowledged; never commit past a failed message.
		for h(ctx, msg) != nil {
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(100 * time.Millisecond):
			}
		}
		if err := c.r.CommitMessages(ctx, m); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			// Not fatal: the message is redelivered and deduplicated, or a later commit covers it.
			slog.Warn("kafka commit failed", "partition", m.Partition, "offset", m.Offset, "err", err)
		}
	}
}

func (c *kafkaConsumer) Close() error { return c.r.Close() }

// EnsureKafkaTopics creates any missing topics with the broker's default partition count and
// replication factor. Without it, the first writes to a new topic fail while auto-creation catches
// up, and a consumer group formed before its topic exists is assigned no partitions.
func EnsureKafkaTopics(ctx context.Context, brokers []string, topics ...string) error {
	req := &kafka.CreateTopicsRequest{Addr: kafka.TCP(brokers...)}
	for _, t := range topics {
		req.Topics = append(req.Topics, kafka.TopicConfig{Topic: t, NumPartitions: -1, ReplicationFactor: -1})
	}
	res, err := (&kafka.Client{}).CreateTopics(ctx, req)
	if err != nil {
		return err
	}
	for t, err := range res.Errors {
		if err != nil && !errors.Is(err, kafka.TopicAlreadyExists) {
			return fmt.Errorf("create topic %s: %w", t, err)
		}
	}
	return nil
}
