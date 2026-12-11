package backoff

import (
	"context"
	"testing"
	"time"
)

func TestNextStaysUnderDoublingCeiling(t *testing.T) {
	b := Backoff{Initial: 500 * time.Millisecond, Max: 30 * time.Second}
	ceilings := []time.Duration{500 * time.Millisecond, time.Second, 2 * time.Second, 4 * time.Second,
		8 * time.Second, 16 * time.Second, 30 * time.Second, 30 * time.Second}
	for i, ceiling := range ceilings {
		if d := b.Next(); d < 0 || d > ceiling {
			t.Errorf("attempt %d: delay %v outside [0, %v]", i, d, ceiling)
		}
	}
}

func TestResetStartsOver(t *testing.T) {
	b := Backoff{Initial: time.Millisecond, Max: time.Hour}
	for range 20 {
		b.Next()
	}
	b.Reset()
	if d := b.Next(); d > time.Millisecond {
		t.Errorf("delay after reset = %v, want <= 1ms", d)
	}
}

func TestSleepStopsOnCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if Sleep(ctx, time.Hour) {
		t.Error("Sleep returned true for a cancelled context")
	}
}
