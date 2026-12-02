package jobs

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

type testEnv struct {
	t       *testing.T
	pool    *pgxpool.Pool
	handler http.Handler
}

func newTestEnv(t *testing.T) *testEnv {
	t.Helper()
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		url = "postgres://pipeline:pipeline@localhost:5432/pipeline"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, url)
	if err == nil {
		err = pool.Ping(ctx)
	}
	if err != nil {
		t.Skipf("postgres not available: %v", err)
	}
	t.Cleanup(pool.Close)
	return &testEnv{t: t, pool: pool, handler: NewHandler(NewStore(pool))}
}

func (e *testEnv) uniqueText(label string) string {
	return fmt.Sprintf("%s %s %s", e.t.Name(), label, uuid.NewString())
}

func (e *testEnv) do(method, path, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, bytes.NewBufferString(body))
	rec := httptest.NewRecorder()
	e.handler.ServeHTTP(rec, req)
	return rec
}

func (e *testEnv) postText(text string) (*httptest.ResponseRecorder, JobRef) {
	body, _ := json.Marshal(createJobRequest{Text: text})
	rec := e.do(http.MethodPost, "/jobs", string(body))
	var ref JobRef
	if rec.Code == http.StatusCreated || rec.Code == http.StatusOK {
		if err := json.Unmarshal(rec.Body.Bytes(), &ref); err != nil {
			e.t.Fatalf("decode response: %v", err)
		}
		e.t.Cleanup(func() {
			e.pool.Exec(context.Background(), `DELETE FROM jobs WHERE id = $1`, ref.ID)
		})
	}
	return rec, ref
}

func TestCreateJobReturnsCreated(t *testing.T) {
	env := newTestEnv(t)
	rec, ref := env.postText(env.uniqueText("new"))

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201; body %s", rec.Code, rec.Body)
	}
	if ref.Status != StatusPending {
		t.Errorf("status = %q, want pending", ref.Status)
	}
	if got, want := rec.Header().Get("Location"), "/jobs/"+ref.ID.String(); got != want {
		t.Errorf("Location = %q, want %q", got, want)
	}
}

func TestDuplicateTextReturnsExistingJob(t *testing.T) {
	env := newTestEnv(t)
	text := env.uniqueText("dup")

	_, first := env.postText(text)
	rec, second := env.postText(text)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if second != first {
		t.Errorf("got %+v, want %+v", second, first)
	}
	if rec.Header().Get("Location") != "" {
		t.Error("duplicate response should not set Location")
	}
}

func TestNormalizationMatchesTrimmedAndCRLFText(t *testing.T) {
	env := newTestEnv(t)
	base := env.uniqueText("norm")

	_, first := env.postText(base + "\nline two")
	rec, second := env.postText("  \t" + base + "\r\nline two\r\n  ")

	if rec.Code != http.StatusOK || second.ID != first.ID {
		t.Fatalf("status = %d, id = %s; want 200 and %s", rec.Code, second.ID, first.ID)
	}
}

func TestNormalizationKeepsCaseAndInnerSpaces(t *testing.T) {
	env := newTestEnv(t)
	base := env.uniqueText("keep")

	_, original := env.postText(base + " ACME Ltd")
	for _, variant := range []string{base + " acme ltd", base + " ACME  Ltd"} {
		rec, ref := env.postText(variant)
		if rec.Code != http.StatusCreated || ref.ID == original.ID {
			t.Errorf("%q: status = %d, want 201 with a new id", variant, rec.Code)
		}
	}
}

func TestConcurrentDuplicatesCreateOneJob(t *testing.T) {
	env := newTestEnv(t)
	text := env.uniqueText("race")
	const requests = 20

	var wg sync.WaitGroup
	codes := make([]int, requests)
	refs := make([]JobRef, requests)
	for i := range requests {
		wg.Add(1)
		go func() {
			defer wg.Done()
			body, _ := json.Marshal(createJobRequest{Text: text})
			rec := env.do(http.MethodPost, "/jobs", string(body))
			codes[i] = rec.Code
			json.Unmarshal(rec.Body.Bytes(), &refs[i])
		}()
	}
	wg.Wait()
	t.Cleanup(func() {
		env.pool.Exec(context.Background(), `DELETE FROM jobs WHERE input = $1`, text)
	})

	created := 0
	for i := range requests {
		switch codes[i] {
		case http.StatusCreated:
			created++
		case http.StatusOK:
		default:
			t.Fatalf("request %d: status = %d", i, codes[i])
		}
		if refs[i].ID != refs[0].ID {
			t.Errorf("request %d: id = %s, want %s", i, refs[i].ID, refs[0].ID)
		}
	}
	if created != 1 {
		t.Errorf("created = %d, want exactly 1", created)
	}

	var rows int
	env.pool.QueryRow(context.Background(), `SELECT count(*) FROM jobs WHERE input = $1`, text).Scan(&rows)
	if rows != 1 {
		t.Errorf("rows in db = %d, want 1", rows)
	}
}

func TestCreateJobRejectsBadInput(t *testing.T) {
	env := newTestEnv(t)
	cases := map[string]string{
		"malformed json":  `{"text":`,
		"not an object":   `"hello"`,
		"missing text":    `{}`,
		"empty text":      `{"text": ""}`,
		"unknown field":   `{"text":"hello","foo":1}`,
		"trailing text":   `{"text":"hello"} garbage`,
		"second object":   `{"text":"hello"}{"text":"bye"}`,
		"trailing brace":  `{"text":"hello"}}`,
		"text not string": `{"text":123}`,
		"whitespace only": `{"text": " \r\n\t "}`,
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			rec := env.do(http.MethodPost, "/jobs", body)
			if rec.Code != http.StatusBadRequest {
				t.Errorf("status = %d, want 400", rec.Code)
			}
		})
	}
}

func TestCreateJobAcceptsInvoiceTextWithTrailingNewline(t *testing.T) {
	env := newTestEnv(t)
	text := env.uniqueText("Hi, attached invoice #4471 from ACME Ltd, total 1,250.00 USD, due Jan 15")
	body, _ := json.Marshal(createJobRequest{Text: text})
	t.Cleanup(func() {
		env.pool.Exec(context.Background(), `DELETE FROM jobs WHERE input = $1`, text)
	})

	rec := env.do(http.MethodPost, "/jobs", string(body)+"\r\n")
	if rec.Code != http.StatusCreated {
		t.Errorf("status = %d, want 201; body %s", rec.Code, rec.Body)
	}
}

func TestGetJobReturnsStoredJob(t *testing.T) {
	env := newTestEnv(t)
	text := env.uniqueText("get")
	_, ref := env.postText("  " + text + "  ")

	rec := env.do(http.MethodGet, "/jobs/"+ref.ID.String(), "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	var job Job
	if err := json.Unmarshal(rec.Body.Bytes(), &job); err != nil {
		t.Fatal(err)
	}
	if job.ID != ref.ID || job.Status != StatusPending || job.Input != text {
		t.Errorf("got %+v", job)
	}
}

func TestGetUnknownJobReturnsNotFound(t *testing.T) {
	env := newTestEnv(t)
	for _, id := range []string{uuid.NewString(), "not-a-uuid"} {
		rec := env.do(http.MethodGet, "/jobs/"+id, "")
		if rec.Code != http.StatusNotFound {
			t.Errorf("GET %s: status = %d, want 404", id, rec.Code)
		}
	}
}
