package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
)

func (e *testEnv) insertJob(status Status, age time.Duration) (id uuid.UUID, input string) {
	e.t.Helper()
	id, input = uuid.New(), e.uniqueText(string(status))
	_, err := e.pool.Exec(context.Background(), `
		INSERT INTO jobs (id, content_hash, input, status, updated_at)
		VALUES ($1, $2, $3, $4, now() - make_interval(secs => $5))`,
		id, contentHash(input), input, status, age.Seconds())
	if err != nil {
		e.t.Fatal(err)
	}
	e.t.Cleanup(func() {
		e.pool.Exec(context.Background(), `DELETE FROM jobs WHERE id = $1`, id)
	})
	return id, input
}

func (e *testEnv) getJob(id uuid.UUID) Job {
	e.t.Helper()
	job, err := NewStore(e.pool).Get(context.Background(), id)
	if err != nil {
		e.t.Fatal(err)
	}
	return job
}

func TestClaim(t *testing.T) {
	cases := []struct {
		name   string
		status Status
		age    time.Duration
		wantOK bool
	}{
		{"pending", StatusPending, 0, true},
		{"done", StatusDone, 10 * time.Minute, false},
		{"failed", StatusFailed, 10 * time.Minute, false},
		{"processing 1 minute ago", StatusProcessing, time.Minute, false},
		{"processing 10 minutes ago", StatusProcessing, 10 * time.Minute, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := newTestEnv(t)
			id, input := env.insertJob(tc.status, tc.age)
			before := env.getJob(id)

			gotInput, attempt, ok, err := NewStore(env.pool).Claim(context.Background(), id)
			if err != nil {
				t.Fatal(err)
			}
			if ok != tc.wantOK {
				t.Fatalf("ok = %v, want %v", ok, tc.wantOK)
			}

			after := env.getJob(id)
			if !tc.wantOK {
				if !reflect.DeepEqual(after, before) {
					t.Errorf("job changed: got %+v, want %+v", after, before)
				}
				return
			}
			if gotInput != input || attempt != before.Attempts+1 {
				t.Errorf("input = %q, attempt = %d; want %q, %d", gotInput, attempt, input, before.Attempts+1)
			}
			if after.Status != StatusProcessing || after.Attempts != before.Attempts+1 || !after.UpdatedAt.After(before.UpdatedAt) {
				t.Errorf("got %+v", after)
			}
		})
	}
}

func TestClaimUnknownJobIsNotAnError(t *testing.T) {
	env := newTestEnv(t)
	if _, _, ok, err := NewStore(env.pool).Claim(context.Background(), uuid.New()); ok || err != nil {
		t.Errorf("ok = %v, err = %v; want false, nil", ok, err)
	}
}

func TestConcurrentClaimsSucceedOnce(t *testing.T) {
	env := newTestEnv(t)
	id, _ := env.insertJob(StatusPending, 0)
	store := NewStore(env.pool)
	const claims = 10

	start := make(chan struct{})
	results := make([]bool, claims)
	var wg sync.WaitGroup
	for i := range claims {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, _, ok, err := store.Claim(context.Background(), id)
			if err != nil {
				t.Errorf("claim %d: %v", i, err)
			}
			results[i] = ok
		}()
	}
	close(start)
	wg.Wait()

	claimed := 0
	for _, ok := range results {
		if ok {
			claimed++
		}
	}
	if claimed != 1 {
		t.Errorf("claimed = %d, want exactly 1", claimed)
	}
	if attempts := env.getJob(id).Attempts; attempts != 1 {
		t.Errorf("attempts = %d, want 1", attempts)
	}
}

func TestCompleteStoresResultAndClearsError(t *testing.T) {
	env := newTestEnv(t)
	id, _ := env.insertJob(StatusProcessing, time.Minute)
	if _, err := env.pool.Exec(context.Background(), `UPDATE jobs SET error = 'old' WHERE id = $1`, id); err != nil {
		t.Fatal(err)
	}

	if owned, err := NewStore(env.pool).Complete(context.Background(), id, 0, json.RawMessage(`{"echo":"hi"}`)); err != nil || !owned {
		t.Fatalf("owned = %v, err = %v", owned, err)
	}

	job := env.getJob(id)
	var result map[string]string
	if err := json.Unmarshal(job.Result, &result); err != nil {
		t.Fatal(err)
	}
	if job.Status != StatusDone || job.Error != nil || result["echo"] != "hi" {
		t.Errorf("got %+v", job)
	}
}

func TestCompleteIgnoresJobsNotProcessing(t *testing.T) {
	for _, status := range []Status{StatusPending, StatusDone, StatusFailed} {
		t.Run(string(status), func(t *testing.T) {
			env := newTestEnv(t)
			id, _ := env.insertJob(status, time.Minute)
			before := env.getJob(id)

			if owned, err := NewStore(env.pool).Complete(context.Background(), id, 0, json.RawMessage(`{"echo":"hi"}`)); err != nil || owned {
				t.Fatalf("owned = %v, err = %v", owned, err)
			}
			if after := env.getJob(id); !reflect.DeepEqual(after, before) {
				t.Errorf("job changed: got %+v, want %+v", after, before)
			}
		})
	}
}

func TestClaimRedelivered(t *testing.T) {
	cases := []struct {
		name   string
		status Status
		wantOK bool
	}{
		{"pending", StatusPending, true},
		{"processing with valid lease", StatusProcessing, true},
		{"done", StatusDone, false},
		{"failed", StatusFailed, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := newTestEnv(t)
			id, input := env.insertJob(tc.status, time.Minute)
			before := env.getJob(id)

			gotInput, attempt, ok, err := NewStore(env.pool).ClaimRedelivered(context.Background(), id)
			if err != nil {
				t.Fatal(err)
			}
			if ok != tc.wantOK {
				t.Fatalf("ok = %v, want %v", ok, tc.wantOK)
			}

			after := env.getJob(id)
			if !tc.wantOK {
				if !reflect.DeepEqual(after, before) {
					t.Errorf("job changed: got %+v, want %+v", after, before)
				}
				return
			}
			if gotInput != input || attempt != after.Attempts || after.Status != StatusProcessing || after.Attempts != before.Attempts+1 {
				t.Errorf("input = %q, job = %+v", gotInput, after)
			}
		})
	}
}

func TestFindStuck(t *testing.T) {
	env := newTestEnv(t)
	stuckPending, _ := env.insertJob(StatusPending, 3*time.Minute)
	stuckProcessing, _ := env.insertJob(StatusProcessing, 10*time.Minute)
	healthy := map[string]uuid.UUID{}
	healthy["fresh pending"], _ = env.insertJob(StatusPending, time.Minute)
	healthy["processing within lease"], _ = env.insertJob(StatusProcessing, 4*time.Minute)
	healthy["old done"], _ = env.insertJob(StatusDone, time.Hour)
	healthy["old failed"], _ = env.insertJob(StatusFailed, time.Hour)

	ids, err := NewStore(env.pool).FindStuck(context.Background(), 2*time.Minute, 10000)
	if err != nil {
		t.Fatal(err)
	}

	found := map[uuid.UUID]bool{}
	for _, id := range ids {
		found[id] = true
	}
	if !found[stuckPending] || !found[stuckProcessing] {
		t.Errorf("stuck pending found = %v, stuck processing found = %v", found[stuckPending], found[stuckProcessing])
	}
	for name, id := range healthy {
		if found[id] {
			t.Errorf("%s job was returned", name)
		}
	}
}

func TestCompleteIsFencedByAttempt(t *testing.T) {
	env := newTestEnv(t)
	store := NewStore(env.pool)
	ctx := context.Background()
	id, _ := env.insertJob(StatusPending, 0)

	_, zombieAttempt, _, err := store.Claim(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	_, ownerAttempt, ok, err := store.ClaimRedelivered(ctx, id)
	if err != nil || !ok {
		t.Fatalf("second claim: ok = %v, err = %v", ok, err)
	}
	before := env.getJob(id)

	owned, err := store.Complete(ctx, id, zombieAttempt, json.RawMessage(`{"echo":"zombie"}`))
	if err != nil || owned {
		t.Fatalf("zombie complete: owned = %v, err = %v", owned, err)
	}
	if after := env.getJob(id); !reflect.DeepEqual(after, before) {
		t.Fatalf("zombie changed the job: got %+v, want %+v", after, before)
	}

	owned, err = store.Complete(ctx, id, ownerAttempt, json.RawMessage(`{"echo":"owner"}`))
	if err != nil || !owned {
		t.Fatalf("owner complete: owned = %v, err = %v", owned, err)
	}
	job := env.getJob(id)
	if job.Status != StatusDone || string(job.Result) != `{"echo": "owner"}` {
		t.Errorf("got status %q, result %s", job.Status, job.Result)
	}
}

// Republishes only this test's jobs, leaving other rows in the shared DB alone.
func republishOnly(ids ...uuid.UUID) (republish func(context.Context, uuid.UUID) error, calls *[]uuid.UUID) {
	allowed := map[uuid.UUID]bool{}
	for _, id := range ids {
		allowed[id] = true
	}
	calls = &[]uuid.UUID{}
	return func(_ context.Context, id uuid.UUID) error {
		if !allowed[id] {
			return errors.New("not owned by this test")
		}
		*calls = append(*calls, id)
		return nil
	}, calls
}

func TestReconcileRepublishesAndResetsStuckJobs(t *testing.T) {
	env := newTestEnv(t)
	store := NewStore(env.pool)
	ctx := context.Background()
	stuckPending, _ := env.insertJob(StatusPending, 3*time.Minute)
	stuckProcessing, _ := env.insertJob(StatusProcessing, 10*time.Minute)
	publishFails, _ := env.insertJob(StatusPending, 3*time.Minute)
	republish, calls := republishOnly(stuckPending, stuckProcessing)

	result, err := store.Reconcile(ctx, 2*time.Minute, 10000, republish)
	if err != nil || result.Skipped {
		t.Fatalf("result = %+v, err = %v", result, err)
	}
	if len(*calls) != 2 {
		t.Errorf("republished %v, want both stuck jobs", *calls)
	}

	ids, err := store.FindStuck(ctx, 2*time.Minute, 10000)
	if err != nil {
		t.Fatal(err)
	}
	found := map[uuid.UUID]bool{}
	for _, id := range ids {
		found[id] = true
	}
	if found[stuckPending] || found[stuckProcessing] {
		t.Error("republished job was found again right after")
	}
	if !found[publishFails] {
		t.Error("job whose publish failed should still be stuck")
	}

	for _, id := range []uuid.UUID{stuckPending, stuckProcessing} {
		if _, _, ok, err := store.Claim(ctx, id); err != nil || !ok {
			t.Errorf("republished job %s not claimable: ok = %v, err = %v", id, ok, err)
		}
	}
}

func TestReconcileSkipsWhileAnotherRunHoldsTheLock(t *testing.T) {
	env := newTestEnv(t)
	store := NewStore(env.pool)
	ctx := context.Background()
	stuck, _ := env.insertJob(StatusPending, 3*time.Minute)
	republish, calls := republishOnly(stuck)

	other, err := env.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := other.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, reconcileLockKey); err != nil {
		t.Fatal(err)
	}

	result, err := store.Reconcile(ctx, 2*time.Minute, 10000, republish)
	if err != nil || !result.Skipped || len(*calls) != 0 {
		t.Fatalf("while locked: result = %+v, calls = %d, err = %v", result, len(*calls), err)
	}

	if err := other.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	result, err = store.Reconcile(ctx, 2*time.Minute, 10000, republish)
	if err != nil || result.Skipped || len(*calls) != 1 {
		t.Errorf("after unlock: result = %+v, calls = %d, err = %v", result, len(*calls), err)
	}
}

func TestRetryAndFailAreFenced(t *testing.T) {
	cases := []struct {
		name       string
		update     func(s *Store, ctx context.Context, id uuid.UUID, attempt int, errMsg string) (bool, error)
		wantStatus Status
	}{
		{"retry", (*Store).Retry, StatusPending},
		{"fail", (*Store).Fail, StatusFailed},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := newTestEnv(t)
			store := NewStore(env.pool)
			ctx := context.Background()
			id, _ := env.insertJob(StatusPending, 0)

			_, oldTicket, _, err := store.Claim(ctx, id)
			if err != nil {
				t.Fatal(err)
			}
			_, currentTicket, _, err := store.ClaimRedelivered(ctx, id)
			if err != nil {
				t.Fatal(err)
			}
			before := env.getJob(id)

			owned, err := tc.update(store, ctx, id, oldTicket, "zombie error")
			if err != nil || owned {
				t.Fatalf("old ticket: owned = %v, err = %v", owned, err)
			}
			if after := env.getJob(id); !reflect.DeepEqual(after, before) {
				t.Fatalf("old ticket changed the job: got %+v, want %+v", after, before)
			}

			owned, err = tc.update(store, ctx, id, currentTicket, "real error")
			if err != nil || !owned {
				t.Fatalf("current ticket: owned = %v, err = %v", owned, err)
			}
			job := env.getJob(id)
			if job.Status != tc.wantStatus || job.Error == nil || *job.Error != "real error" || job.Attempts != currentTicket {
				t.Errorf("got %+v", job)
			}
		})
	}
}
