package queue

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"

	"extract-pipeline/internal/backoff"
)

const (
	reconnectInitialDelay = 500 * time.Millisecond
	reconnectMaxDelay     = 30 * time.Second
)

var ErrNotConnected = errors.New("rabbitmq not connected")

// ReconnectingPublisher keeps a Publisher alive across broker restarts.
type ReconnectingPublisher struct {
	url       string
	queueName string

	mu        sync.RWMutex
	conn      *amqp.Connection
	publisher *Publisher

	stop context.CancelFunc
	done chan struct{}
}

// NewReconnectingPublisher never fails: if RabbitMQ is down it keeps retrying.
func NewReconnectingPublisher(url, queueName string) *ReconnectingPublisher {
	ctx, stop := context.WithCancel(context.Background())
	p := &ReconnectingPublisher{url: url, queueName: queueName, stop: stop, done: make(chan struct{})}

	conn, publisher, err := p.connect()
	if err != nil {
		slog.Warn("rabbitmq unavailable, will keep retrying", "err", err)
	} else {
		p.set(conn, publisher)
		slog.Info("rabbitmq connected")
	}
	go p.run(ctx, conn, publisher)
	return p
}

// PublishJob returns ErrNotConnected at once instead of waiting for a reconnect.
func (p *ReconnectingPublisher) PublishJob(ctx context.Context, id uuid.UUID) error {
	p.mu.RLock()
	publisher := p.publisher
	p.mu.RUnlock()
	if publisher == nil {
		return ErrNotConnected
	}
	return publisher.PublishJob(ctx, id)
}

func (p *ReconnectingPublisher) Close() {
	p.stop()
	<-p.done
}

func (p *ReconnectingPublisher) run(ctx context.Context, conn *amqp.Connection, publisher *Publisher) {
	defer close(p.done)
	retry := backoff.Backoff{Initial: reconnectInitialDelay, Max: reconnectMaxDelay}

	for {
		if conn == nil {
			wait := retry.Next()
			if !backoff.Sleep(ctx, wait) {
				return
			}
			var err error
			conn, publisher, err = p.connect()
			if err != nil {
				slog.Warn("rabbitmq reconnect failed", "err", err, "waited", wait.Round(time.Millisecond))
				continue
			}
			slog.Info("rabbitmq reconnected")
		}

		connectedAt := time.Now()
		p.set(conn, publisher)
		lost := waitForClose(ctx, conn, publisher.channel)
		p.set(nil, nil)
		conn.Close()
		if !lost {
			return
		}
		// Only a stable connection resets backoff, so a flapping broker isn't hammered.
		if time.Since(connectedAt) > reconnectMaxDelay {
			retry.Reset()
		}
		conn = nil
	}
}

// waitForClose reports true if the connection or channel closed, false on shutdown.
func waitForClose(ctx context.Context, conn *amqp.Connection, channel *amqp.Channel) bool {
	connClosed := conn.NotifyClose(make(chan *amqp.Error, 1))
	channelClosed := channel.NotifyClose(make(chan *amqp.Error, 1))
	select {
	case <-ctx.Done():
		return false
	case err := <-connClosed:
		slog.Warn("rabbitmq connection closed", "err", err)
	case err := <-channelClosed:
		slog.Warn("rabbitmq channel closed", "err", err)
	}
	return true
}

func (p *ReconnectingPublisher) set(conn *amqp.Connection, publisher *Publisher) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.conn = conn
	p.publisher = publisher
}

func (p *ReconnectingPublisher) connect() (*amqp.Connection, *Publisher, error) {
	conn, err := Dial(p.url)
	if err != nil {
		return nil, nil, fmt.Errorf("connect to rabbitmq: %w", err)
	}
	channel, err := conn.Channel()
	if err != nil {
		conn.Close()
		return nil, nil, fmt.Errorf("open rabbitmq channel: %w", err)
	}
	publisher, err := NewPublisher(channel, p.queueName)
	if err != nil {
		conn.Close()
		return nil, nil, fmt.Errorf("create publisher: %w", err)
	}
	return conn, publisher, nil
}
