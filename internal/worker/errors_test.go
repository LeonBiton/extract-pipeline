package worker

import (
	"context"
	"errors"
	"fmt"
	"testing"
)

func TestIsPermanent(t *testing.T) {
	base := errors.New("boom")
	cases := map[string]struct {
		err  error
		want bool
	}{
		"nil":               {nil, false},
		"plain":             {base, false},
		"permanent":         {Permanent(base), true},
		"wrapped permanent": {fmt.Errorf("work: %w", Permanent(base)), true},
	}
	for name, tc := range cases {
		if got := IsPermanent(tc.err); got != tc.want {
			t.Errorf("%s: IsPermanent = %v, want %v", name, got, tc.want)
		}
	}
	if Permanent(nil) != nil {
		t.Error("Permanent(nil) should be nil")
	}
	if !errors.Is(Permanent(base), base) {
		t.Error("Permanent should keep the original error reachable")
	}
}

func TestFakeWorkClassifiesErrors(t *testing.T) {
	work := FakeWork(0)
	cases := map[string]struct {
		wantErr       bool
		wantPermanent bool
	}{
		"invoice 4471":       {false, false},
		"invoice #fail":      {true, false},
		"invoice #poison":    {true, true},
		"both #fail #poison": {true, true},
	}
	for input, tc := range cases {
		_, err := work(context.Background(), input)
		if (err != nil) != tc.wantErr || IsPermanent(err) != tc.wantPermanent {
			t.Errorf("%q: err = %v, permanent = %v", input, err, IsPermanent(err))
		}
	}
}
