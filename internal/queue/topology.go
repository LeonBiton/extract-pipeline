package queue

import (
	"fmt"
	"math/rand/v2"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Each retry tier gets one queue per percentage of its delay.
var retryJitterPercents = []int{80, 100, 120}

type Topology struct {
	Jobs       string
	DeadLetter string
	// Tier i serves attempt i+1; the last tier serves all later attempts.
	RetryTiers []time.Duration
}

func DefaultTopology() Topology {
	return Topology{
		Jobs:       JobsQueue,
		DeadLetter: JobsQueue + ".dlq",
		RetryTiers: []time.Duration{5 * time.Second, 30 * time.Second, 2 * time.Minute},
	}
}

type retryQueue struct {
	name string
	ttl  time.Duration
}

func (t Topology) Declare(channel *amqp.Channel) error {
	if err := Declare(channel, t.Jobs); err != nil {
		return err
	}
	if err := Declare(channel, t.DeadLetter); err != nil {
		return err
	}
	for _, q := range t.retryQueues() {
		args := amqp.Table{
			"x-message-ttl":             q.ttl.Milliseconds(),
			"x-dead-letter-exchange":    "",
			"x-dead-letter-routing-key": t.Jobs,
		}
		if _, err := channel.QueueDeclare(q.name, true, false, false, false, args); err != nil {
			return fmt.Errorf("declare retry queue %s: %w", q.name, err)
		}
	}
	return nil
}

func (t Topology) Queues() []string {
	names := []string{t.Jobs, t.DeadLetter}
	for _, q := range t.retryQueues() {
		names = append(names, q.name)
	}
	return names
}

// RetryQueue picks a random queue of the attempt's tier, for jitter.
func (t Topology) RetryQueue(attempt int) string {
	return t.retryQueueName(t.tierFor(attempt), rand.IntN(len(retryJitterPercents)))
}

func (t Topology) ShortestRetryQueue() string {
	return t.RetryQueue(1)
}

func (t Topology) MaxRetryDelay() time.Duration {
	longest := t.RetryTiers[len(t.RetryTiers)-1]
	return jittered(longest, retryJitterPercents[len(retryJitterPercents)-1])
}

func (t Topology) tierFor(attempt int) int {
	return min(max(attempt, 1), len(t.RetryTiers)) - 1
}

func (t Topology) retryQueues() []retryQueue {
	var queues []retryQueue
	for tier, delay := range t.RetryTiers {
		for variant, percent := range retryJitterPercents {
			queues = append(queues, retryQueue{name: t.retryQueueName(tier, variant), ttl: jittered(delay, percent)})
		}
	}
	return queues
}

func (t Topology) retryQueueName(tier, variant int) string {
	return fmt.Sprintf("%s.retry.%s.%c", t.Jobs, durationLabel(t.RetryTiers[tier]), 'a'+variant)
}

func jittered(delay time.Duration, percent int) time.Duration {
	return delay * time.Duration(percent) / 100
}

func durationLabel(d time.Duration) string {
	switch {
	case d%time.Minute == 0:
		return fmt.Sprintf("%dm", d/time.Minute)
	case d%time.Second == 0:
		return fmt.Sprintf("%ds", d/time.Second)
	default:
		return fmt.Sprintf("%dms", d.Milliseconds())
	}
}
