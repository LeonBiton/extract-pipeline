package queue

import (
	"fmt"

	amqp "github.com/rabbitmq/amqp091-go"
)

const JobsQueue = "jobs"

func Declare(channel *amqp.Channel, queueName string) error {
	if _, err := channel.QueueDeclare(queueName, true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare queue: %w", err)
	}
	return nil
}
