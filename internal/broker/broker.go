// Package broker abstracts the message queue so the service can run on Kafka or in memory.
package broker

import "context"

// Message is one record on a topic.
type Message struct {
	Topic     string
	Key       []byte
	Value     []byte
	Partition int
	Offset    int64
}

// Producer publishes messages. Messages with the same key go to the same partition,
// which preserves per-key ordering.
type Producer interface {
	Publish(ctx context.Context, msg Message) error
	Close() error
}

// Handler processes one message. Returning nil acknowledges (commits) it;
// returning an error leaves it uncommitted so it is delivered again.
type Handler func(ctx context.Context, msg Message) error

// Consumer reads a topic and calls the handler until ctx is cancelled.
type Consumer interface {
	Run(ctx context.Context, h Handler) error
	Close() error
}
