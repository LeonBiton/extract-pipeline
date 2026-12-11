package queue

import (
	"fmt"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

const JobsQueue = "jobs"

const (
	dialTimeout = 3 * time.Second
	heartbeat   = 5 * time.Second
)

// Dial fails fast and detects a dead broker within a few heartbeats.
func Dial(url string) (*amqp.Connection, error) {
	return amqp.DialConfig(url, amqp.Config{
		Heartbeat: heartbeat,
		Dial:      amqp.DefaultDial(dialTimeout),
	})
}

func Declare(channel *amqp.Channel, queueName string) error {
	if _, err := channel.QueueDeclare(queueName, true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare queue: %w", err)
	}
	return nil
}
