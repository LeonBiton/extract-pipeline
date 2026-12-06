package queue

import (
	"context"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"
)

func openChannel(t *testing.T) *amqp.Channel {
	t.Helper()
	url := os.Getenv("RABBITMQ_URL")
	if url == "" {
		url = "amqp://guest:guest@localhost:5672/"
	}
	conn, err := amqp.Dial(url)
	if err != nil {
		t.Skipf("rabbitmq not available: %v", err)
	}
	t.Cleanup(func() { conn.Close() })
	channel, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	return channel
}

func TestPublishReceivesBrokerConfirm(t *testing.T) {
	channel := openChannel(t)
	queueName := "test-jobs-" + uuid.NewString()
	publisher, err := NewPublisher(channel, queueName)
	if err != nil {
		t.Fatal(err)
	}
	defer channel.QueueDelete(queueName, false, false, false)
	confirms := channel.NotifyPublish(make(chan amqp.Confirmation, 1))

	if err := publisher.PublishJob(context.Background(), uuid.New()); err != nil {
		t.Fatal(err)
	}
	select {
	case confirm := <-confirms:
		if !confirm.Ack || confirm.DeliveryTag != 1 {
			t.Errorf("got %+v, want ack for delivery 1", confirm)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no confirm received")
	}
}

func TestPublishReturnsErrorOnNack(t *testing.T) {
	channel := openChannel(t)
	queueName := "test-jobs-" + uuid.NewString()
	publisher, err := NewPublisher(channel, queueName)
	if err != nil {
		t.Fatal(err)
	}
	defer channel.QueueDelete(queueName, false, false, false)
	if _, err := channel.QueueDelete(queueName, false, false, false); err != nil {
		t.Fatal(err)
	}
	rejectAll := amqp.Table{"x-max-length": int32(0), "x-overflow": "reject-publish"}
	if _, err := channel.QueueDeclare(queueName, true, false, false, false, rejectAll); err != nil {
		t.Fatal(err)
	}

	if err := publisher.PublishJob(context.Background(), uuid.New()); !errors.Is(err, ErrNacked) {
		t.Errorf("err = %v, want ErrNacked", err)
	}
}

func TestWaitForConfirmReturnsErrorOnTimeout(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	neverConfirmed := &amqp.DeferredConfirmation{}
	if err := waitForConfirm(ctx, neverConfirmed); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("err = %v, want deadline exceeded", err)
	}
}

func TestConcurrentPublishesAllArrive(t *testing.T) {
	channel := openChannel(t)
	queueName := "test-jobs-" + uuid.NewString()
	publisher, err := NewPublisher(channel, queueName)
	if err != nil {
		t.Fatal(err)
	}
	defer channel.QueueDelete(queueName, false, false, false)

	const messages = 50
	expected := make(map[string]bool, messages)
	var wg sync.WaitGroup
	for range messages {
		id := uuid.New()
		expected[id.String()] = true
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := publisher.PublishJob(context.Background(), id); err != nil {
				t.Errorf("publish: %v", err)
			}
		}()
	}
	wg.Wait()

	deliveries, err := channel.Consume(queueName, "", true, false, false, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	timeout := time.After(5 * time.Second)
	for len(expected) > 0 {
		select {
		case message := <-deliveries:
			if !expected[string(message.Body)] {
				t.Fatalf("unexpected or repeated body %q", message.Body)
			}
			if message.DeliveryMode != amqp.Persistent {
				t.Error("message is not persistent")
			}
			delete(expected, string(message.Body))
		case <-timeout:
			t.Fatalf("%d messages did not arrive", len(expected))
		}
	}
}
