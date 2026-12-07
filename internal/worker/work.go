package worker

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"
)

type WorkFunc func(ctx context.Context, input string) (json.RawMessage, error)

var (
	errFakeTemporary = errors.New("fake temporary failure (#fail)")
	errFakePermanent = errors.New("fake permanent failure (#poison)")
)

// FakeWork echoes the input; "#fail" and "#poison" simulate failures.
func FakeWork(duration time.Duration) WorkFunc {
	return func(_ context.Context, input string) (json.RawMessage, error) {
		time.Sleep(duration)
		switch {
		case strings.Contains(input, "#poison"):
			return nil, Permanent(errFakePermanent)
		case strings.Contains(input, "#fail"):
			return nil, errFakeTemporary
		}
		return json.Marshal(map[string]string{"echo": input})
	}
}
