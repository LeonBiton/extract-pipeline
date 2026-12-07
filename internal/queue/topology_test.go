package queue

import (
	"strings"
	"testing"
	"time"
)

func TestDefaultTopologyRetryQueues(t *testing.T) {
	want := map[string]time.Duration{
		"jobs.retry.5s.a": 4 * time.Second, "jobs.retry.5s.b": 5 * time.Second, "jobs.retry.5s.c": 6 * time.Second,
		"jobs.retry.30s.a": 24 * time.Second, "jobs.retry.30s.b": 30 * time.Second, "jobs.retry.30s.c": 36 * time.Second,
		"jobs.retry.2m.a": 96 * time.Second, "jobs.retry.2m.b": 120 * time.Second, "jobs.retry.2m.c": 144 * time.Second,
	}
	got := DefaultTopology().retryQueues()
	if len(got) != len(want) {
		t.Fatalf("got %d queues, want %d", len(got), len(want))
	}
	for _, q := range got {
		if want[q.name] != q.ttl {
			t.Errorf("%s: ttl = %v, want %v", q.name, q.ttl, want[q.name])
		}
	}
	if d := DefaultTopology().MaxRetryDelay(); d != 144*time.Second {
		t.Errorf("max retry delay = %v, want 144s", d)
	}
}

func TestRetryQueueTierByAttempt(t *testing.T) {
	topology := DefaultTopology()
	cases := map[int]string{0: "5s", 1: "5s", 2: "30s", 3: "2m", 4: "2m", 50: "2m"}
	for attempt, tier := range cases {
		prefix := "jobs.retry." + tier + "."
		variants := map[string]bool{}
		for range 300 {
			name := topology.RetryQueue(attempt)
			if !strings.HasPrefix(name, prefix) {
				t.Fatalf("attempt %d: got %s, want tier %s", attempt, name, tier)
			}
			variants[name] = true
		}
		if len(variants) != len(retryJitterPercents) {
			t.Errorf("attempt %d: used %d of %d jitter queues", attempt, len(variants), len(retryJitterPercents))
		}
	}
}
