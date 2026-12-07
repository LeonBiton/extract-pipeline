package queue

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"
)

const confirmTimeout = 5 * time.Second

var ErrNacked = errors.New("broker nacked message")

type Publisher struct {
	mu        sync.Mutex // amqp channels are not thread-safe
	channel   *amqp.Channel
	queueName string
}

func NewPublisher(channel *amqp.Channel, queueName string) (*Publisher, error) {
	if err := Declare(channel, queueName); err != nil {
		return nil, err
	}
	if err := channel.Confirm(false); err != nil {
		return nil, fmt.Errorf("enable confirm mode: %w", err)
	}
	return &Publisher{channel: channel, queueName: queueName}, nil
}

func (p *Publisher) PublishJob(ctx context.Context, id uuid.UUID) error {
	return p.Publish(ctx, p.queueName, []byte(id.String()))
}

// Publish sends body to queueName and waits for the broker's confirm.
func (p *Publisher) Publish(ctx context.Context, queueName string, body []byte) error {
	confirmation, err := p.send(ctx, queueName, body)
	if err != nil {
		return err
	}
	return waitForConfirm(ctx, confirmation)
}

func (p *Publisher) send(ctx context.Context, queueName string, body []byte) (*amqp.DeferredConfirmation, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	// ctx is checked only before publishing; cannot interrupt in-flight I/O.
	return p.channel.PublishWithDeferredConfirmWithContext(ctx, "", queueName, false, false, amqp.Publishing{
		DeliveryMode: amqp.Persistent,
		ContentType:  "text/plain",
		Body:         body,
	})
}

func waitForConfirm(ctx context.Context, confirmation *amqp.DeferredConfirmation) error {
	ctx, cancel := context.WithTimeout(ctx, confirmTimeout)
	defer cancel()

	acked, err := confirmation.WaitContext(ctx)
	if err != nil {
		return fmt.Errorf("wait for broker confirm: %w", err)
	}
	if !acked {
		return ErrNacked
	}
	return nil
}
