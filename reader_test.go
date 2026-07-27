package kafka

import (
	"context"
	"testing"
	"time"
)

// ... (rest of reader_test.go remains unchanged) ...

func TestReaderRebalanceCommitFlush(t *testing.T) {
	topic := makeTopic()
	defer deleteTopic(t, topic)

	w := newTestWriter(writerConfig{
		Topic: topic,
	})
	defer w.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	err := w.WriteMessages(ctx,
		Message{Value: []byte("message-1")},
		Message{Value: []byte("message-2")},
	)
	if err != nil {
		t.Fatal(err)
	}

	groupID := makeGroupID()

	r1 := NewReader(ReaderConfig{
		Brokers:        []string{kafkaAddr},
		GroupID:        groupID,
		Topic:          topic,
		CommitInterval: 1 * time.Second,
	})
	defer r1.Close()

	m1, err := r1.ReadMessage(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if string(m1.Value) != "message-1" {
		t.Fatalf("expected message-1, got %s", m1.Value)
	}

	r2 := NewReader(ReaderConfig{
		Brokers:        []string{kafkaAddr},
		GroupID:        groupID,
		Topic:          topic,
		CommitInterval: 1 * time.Second,
	})
	defer r2.Close()

	m2, err := r2.ReadMessage(ctx)
	if err != nil {
		m2, err = r1.ReadMessage(ctx)
		if err != nil {
			t.Fatal(err)
		}
	}

	if string(m2.Value) != "message-2" {
		t.Fatalf("expected message-2, got %s", m2.Value)
	}
}