package queue

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
)

func rabbitURL() string {
	if url := os.Getenv("RABBITMQ_URL"); url != "" {
		return url
	}
	return "amqp://guest:guest@localhost:5672/"
}

func TestReconnectingPublisherRecoversAfterConnectionLoss(t *testing.T) {
	cleanup := openChannel(t)
	queueName := "test-jobs-" + uuid.NewString()
	t.Cleanup(func() { cleanup.QueueDelete(queueName, false, false, false) })

	publisher := NewReconnectingPublisher(rabbitURL(), queueName)
	defer publisher.Close()
	if err := publisher.PublishJob(context.Background(), uuid.New()); err != nil {
		t.Fatalf("publish before connection loss: %v", err)
	}

	publisher.mu.RLock()
	original := publisher.conn
	publisher.mu.RUnlock()
	original.Close()

	deadline := time.Now().Add(10 * time.Second)
	var err error
	for time.Now().Before(deadline) {
		if err = publisher.PublishJob(context.Background(), uuid.New()); err == nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("publish never recovered: %v", err)
	}

	publisher.mu.RLock()
	current := publisher.conn
	publisher.mu.RUnlock()
	if current == original {
		t.Error("publish succeeded on the closed connection")
	}
	queue, err := cleanup.QueueDeclarePassive(queueName, true, false, false, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	if queue.Messages != 2 {
		t.Errorf("queue has %d messages, want 2", queue.Messages)
	}
}

func TestReconnectingPublisherFailsFastWhileDisconnected(t *testing.T) {
	publisher := NewReconnectingPublisher("amqp://guest:guest@127.0.0.1:1/", "unused")
	defer publisher.Close()

	start := time.Now()
	err := publisher.PublishJob(context.Background(), uuid.New())
	if !errors.Is(err, ErrNotConnected) {
		t.Fatalf("err = %v, want ErrNotConnected", err)
	}
	if elapsed := time.Since(start); elapsed > 50*time.Millisecond {
		t.Errorf("publish took %v, want immediate failure", elapsed)
	}
}

func TestReconnectingPublisherCloseStopsRetrying(t *testing.T) {
	publisher := NewReconnectingPublisher("amqp://guest:guest@127.0.0.1:1/", "unused")
	closed := make(chan struct{})
	go func() {
		publisher.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("Close did not stop the reconnect loop")
	}
}
