package broker

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestSameKeyStaysOrderedOnOnePartition(t *testing.T) {
	m := NewMemory(4)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	const n = 200
	for i := 0; i < n; i++ {
		if err := m.Publish(ctx, Message{Topic: "t", Key: []byte("car-1"), Value: []byte(fmt.Sprint(i))}); err != nil {
			t.Fatal(err)
		}
	}

	var mu sync.Mutex
	var got []string
	partitions := map[int]bool{}
	go m.Consumer("t").Run(ctx, func(_ context.Context, msg Message) error {
		mu.Lock()
		defer mu.Unlock()
		got = append(got, string(msg.Value))
		partitions[msg.Partition] = true
		return nil
	})

	waitFor(t, func() bool { mu.Lock(); defer mu.Unlock(); return len(got) == n })
	mu.Lock()
	defer mu.Unlock()
	for i, v := range got {
		if v != fmt.Sprint(i) {
			t.Fatalf("out of order at %d: got %s", i, v)
		}
	}
	if len(partitions) != 1 {
		t.Fatalf("key spread over %d partitions, want 1", len(partitions))
	}
}

func TestKeysSpreadAcrossPartitions(t *testing.T) {
	m := NewMemory(4)
	ctx := context.Background()
	seen := map[int]bool{}
	for i := 0; i < 100; i++ {
		_ = m.Publish(ctx, Message{Topic: "t", Key: []byte(fmt.Sprintf("car-%d", i))})
	}
	for idx, p := range m.topic("t").parts {
		if len(p.ch) > 0 {
			seen[idx] = true
		}
	}
	if len(seen) < 2 {
		t.Fatalf("100 keys landed on %d partition(s)", len(seen))
	}
}

func TestFailedHandlerIsRedelivered(t *testing.T) {
	m := NewMemory(1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_ = m.Publish(ctx, Message{Topic: "t", Key: []byte("k"), Value: []byte("x")})

	var mu sync.Mutex
	attempts := 0
	go m.Consumer("t").Run(ctx, func(_ context.Context, _ Message) error {
		mu.Lock()
		defer mu.Unlock()
		attempts++
		if attempts < 3 {
			return errors.New("not yet")
		}
		return nil
	})
	waitFor(t, func() bool { mu.Lock(); defer mu.Unlock(); return attempts == 3 })
}

func TestPublishRespectsContext(t *testing.T) {
	m := NewMemory(1)
	ctx, cancel := context.WithCancel(context.Background())
	for i := 0; i < 256; i++ { // fill the partition buffer
		if err := m.Publish(ctx, Message{Topic: "t", Key: []byte("k")}); err != nil {
			t.Fatal(err)
		}
	}
	cancel()
	if err := m.Publish(ctx, Message{Topic: "t", Key: []byte("k")}); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want context.Canceled", err)
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("condition not met in time")
}
