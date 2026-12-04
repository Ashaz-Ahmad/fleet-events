package broker

import (
	"context"
	"hash/fnv"
	"sync"
	"sync/atomic"
	"time"
)

type partition struct {
	mu   sync.Mutex
	ch   chan Message
	next int64
}

type memTopic struct {
	parts []*partition
}

// Memory is an in-process broker with partitioned topics. It mimics the Kafka behaviours the
// service relies on: key-based partitioning, per-partition ordering, and redelivery on handler error.
type Memory struct {
	mu         sync.Mutex
	partitions int
	topics     map[string]*memTopic
	rr         atomic.Uint64
	retryDelay time.Duration
}

// NewMemory creates a broker whose topics each have the given number of partitions.
func NewMemory(partitions int) *Memory {
	if partitions < 1 {
		partitions = 1
	}
	return &Memory{partitions: partitions, topics: make(map[string]*memTopic), retryDelay: 10 * time.Millisecond}
}

func (m *Memory) topic(name string) *memTopic {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, ok := m.topics[name]
	if !ok {
		t = &memTopic{parts: make([]*partition, m.partitions)}
		for i := range t.parts {
			t.parts[i] = &partition{ch: make(chan Message, 256)}
		}
		m.topics[name] = t
	}
	return t
}

// Publish appends msg to the partition chosen by its key.
func (m *Memory) Publish(ctx context.Context, msg Message) error {
	t := m.topic(msg.Topic)
	var idx int
	if len(msg.Key) == 0 {
		idx = int(m.rr.Add(1) % uint64(len(t.parts)))
	} else {
		h := fnv.New32a()
		_, _ = h.Write(msg.Key)
		idx = int(h.Sum32() % uint32(len(t.parts)))
	}
	p := t.parts[idx]
	p.mu.Lock()
	defer p.mu.Unlock()
	msg.Partition, msg.Offset = idx, p.next
	select {
	case p.ch <- msg:
		p.next++
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close is a no-op for the in-memory broker.
func (m *Memory) Close() error { return nil }

// Consumer returns a consumer for one topic. Consumers on the same topic compete for messages,
// like members of one Kafka consumer group.
func (m *Memory) Consumer(topic string) Consumer {
	return &memConsumer{b: m, t: m.topic(topic)}
}

type memConsumer struct {
	b *Memory
	t *memTopic
}

// Run starts one goroutine per partition so a slow partition does not block the others,
// while messages with the same key stay in order.
func (c *memConsumer) Run(ctx context.Context, h Handler) error {
	var wg sync.WaitGroup
	for _, p := range c.t.parts {
		wg.Add(1)
		go func(p *partition) {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case msg := <-p.ch:
					for h(ctx, msg) != nil { // redeliver until acknowledged
						select {
						case <-ctx.Done():
							return
						case <-time.After(c.b.retryDelay):
						}
					}
				}
			}
		}(p)
	}
	wg.Wait()
	return nil
}

// Close is a no-op; cancel the context passed to Run to stop consuming.
func (c *memConsumer) Close() error { return nil }
