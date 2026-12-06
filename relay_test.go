package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

func TestParseEvent(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		valid      bool
	}{
		{"valid", `{"id":"evt-1","type":"order.paid","data":null}`, true},
		{"missing data", `{"id":"evt-1","type":"order.paid"}`, false},
		{"bad ID", `{"id":"../evt","type":"order.paid","data":{}}`, false},
		{"extra JSON", `{"id":"evt","type":"order.paid","data":{}} {}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := parseEvent(strings.NewReader(tc.body)); (err == nil) != tc.valid {
				t.Fatalf("valid = %v, parse error = %v", tc.valid, err)
			}
		})
	}
}

func testStore(t *testing.T) store {
	t.Helper()
	s := testDB(t)
	if err := migrate(t.Context(), s.db); err != nil {
		t.Fatal(err)
	}
	return s
}

func testDB(t *testing.T) store {
	t.Helper()
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL is required for PostgreSQL integration tests")
	}
	ctx := t.Context()
	admin, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)
	schema := fmt.Sprintf("relay_test_%d", time.Now().UnixNano())
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := admin.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	db, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	return store{db: db, subscribers: []string{defaultSubscriber}}
}

func testDelivery(t *testing.T, s store, id, subscriber string) delivery {
	t.Helper()
	deliveries, err := s.deliveries(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range deliveries {
		if d.Subscriber == subscriber {
			return d
		}
	}
	t.Fatalf("delivery %s/%s not found: %+v", id, subscriber, deliveries)
	return delivery{}
}

func TestTimeoutThenRetryProcessesOnce(t *testing.T) {
	s := testStore(t)
	ctx := t.Context()
	handler := api(s, "test-token")
	submit := func(body string, want int) {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, "/events", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer test-token")
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, req)
		if response.Code != want {
			t.Fatalf("POST /events = %d, want %d: %s", response.Code, want, response.Body)
		}
	}
	submit(`{"id":"evt-1","type":"order.paid","data":{"order_id":42}}`, 202)
	submit(`{"id":"evt-1","type":"order.paid","data":{"order_id":42}}`, 202)
	submit(`{"id":"evt-1","type":"order.paid","data":{"order_id":99}}`, 409)

	receiver := httptest.NewServer(demo(s, defaultSubscriber, "test-secret", 3*time.Second, false))
	defer receiver.Close()
	w := worker{
		store: s, client: &http.Client{Timeout: time.Second},
		subscribers: map[string]subscriber{defaultSubscriber: {URL: receiver.URL + "/webhook", Secret: "test-secret"}},
	}
	if worked, err := w.step(ctx); !worked || err != nil {
		t.Fatalf("first step worked = %v, error = %v", worked, err)
	}
	d := testDelivery(t, s, "evt-1", defaultSubscriber)
	if d.Status != "pending" || d.Attempts != 1 ||
		d.LastError == nil || *d.LastError != "receiver request timed out" {
		t.Fatalf("status after timeout: %+v", d)
	}
	if worked, err := w.step(ctx); worked || err != nil {
		t.Fatalf("step before backoff elapsed worked = %v, error = %v", worked, err)
	}
	time.Sleep(time.Second)
	if worked, err := w.step(ctx); !worked || err != nil {
		t.Fatalf("retry worked = %v, error = %v", worked, err)
	}
	submit(`{"id":"evt-1","type":"order.paid","data":{"order_id":42}}`, 202)
	d = testDelivery(t, s, "evt-1", defaultSubscriber)
	if d.Status != "delivered" || d.Attempts != 2 || d.LastError != nil {
		t.Fatalf("status after retry: %+v", d)
	}
	var effects, requests int
	err := s.db.QueryRow(ctx, `
		SELECT count(*), coalesce(sum(requests), 0)
		FROM demo_receipts WHERE event_id = 'evt-1'`,
	).Scan(&effects, &requests)
	if err != nil || effects != 1 || requests != 2 {
		t.Fatalf("effects = %d, requests = %d, error = %v", effects, requests, err)
	}
	history, err := s.history(ctx, "evt-1", defaultSubscriber)
	if err != nil || len(history) != 2 || history[0].Outcome != "retry" ||
		history[0].HTTPStatus != nil || history[1].Outcome != "delivered" {
		t.Fatalf("unexpected attempt history: %+v, error = %v", history, err)
	}
}

func TestExpiredLeaseAndStaleWorker(t *testing.T) {
	s := testStore(t)
	ctx := t.Context()
	e := event{ID: "evt-lease", Type: "order.paid", Data: []byte(`{}`)}
	if err := s.enqueue(ctx, e); err != nil {
		t.Fatal(err)
	}
	var stale job
	for i := 1; i <= maxAttempts; i++ {
		claimed, err := s.claim(ctx)
		if err != nil || claimed.ID != e.ID || claimed.Attempt != i {
			t.Fatalf("claim %d: event = %q, attempt = %d, error = %v", i, claimed.ID, claimed.Attempt, err)
		}
		if _, err := s.claim(ctx); !noRows(err) {
			t.Fatalf("claim during live lease: %v", err)
		}
		if i > 1 {
			if err := s.finish(ctx, stale, "delivered", 0, 204, ""); err != nil {
				t.Fatal(err)
			}
			d := testDelivery(t, s, e.ID, defaultSubscriber)
			if d.Status != "sending" {
				t.Fatalf("stale worker changed state: %+v", d)
			}
		}
		if _, err := s.db.Exec(ctx, "UPDATE deliveries SET ready_at = now()"); err != nil {
			t.Fatal(err)
		}
		stale = claimed
	}
	if _, err := s.claim(ctx); !noRows(err) {
		t.Fatalf("claim after exhaustion: %v", err)
	}
	if err := s.expire(ctx); err != nil {
		t.Fatal(err)
	}
	d := testDelivery(t, s, e.ID, defaultSubscriber)
	if d.Status != "failed" || d.Attempts != maxAttempts {
		t.Fatalf("final state: %+v", d)
	}
	history, err := s.history(ctx, e.ID, defaultSubscriber)
	if err != nil || len(history) != maxAttempts {
		t.Fatalf("history: %+v, error = %v", history, err)
	}
	for _, attempt := range history {
		if attempt.Outcome != "lease_expired" || attempt.FinishedAt == nil {
			t.Fatalf("unclosed lease: %+v", attempt)
		}
	}
}

func TestFanoutAndReplayAfterRetryExhaustion(t *testing.T) {
	s := testStore(t)
	s.subscribers = []string{"audit", "default"}
	ctx := t.Context()
	healthy := httptest.NewServer(demo(s, defaultSubscriber, "first-key", 0, false))
	defer healthy.Close()
	audit := demo(s, "audit", "second-key", 0, false)
	var auditRequests atomic.Int32
	failing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := httptest.NewRecorder()
		audit.ServeHTTP(rec, r)
		code := rec.Code
		if code == 204 && auditRequests.Add(1) <= maxAttempts {
			code = 503 // The side effect has already committed.
		}
		w.WriteHeader(code)
	}))
	defer failing.Close()
	w := worker{store: s, client: healthy.Client(), subscribers: map[string]subscriber{
		defaultSubscriber: {URL: healthy.URL + "/webhook", Secret: "first-key"},
		"audit":           {URL: failing.URL + "/webhook", Secret: "second-key"},
	}}
	e := event{ID: "evt-fanout", Type: "order.paid", Data: []byte(`{}`)}
	if err := s.enqueue(ctx, e); err != nil {
		t.Fatal(err)
	}
	// Changing the configuration cannot change who was enrolled for an accepted event.
	s.subscribers = []string{"extra"}
	if err := s.enqueue(ctx, e); err != nil {
		t.Fatal(err)
	}
	for range maxAttempts + 1 {
		if worked, err := w.step(ctx); !worked || err != nil {
			t.Fatalf("step worked = %v, error = %v", worked, err)
		}
		if _, err := s.db.Exec(ctx, "UPDATE deliveries SET ready_at = now() WHERE status = 'pending'"); err != nil {
			t.Fatal(err)
		}
	}
	if d := testDelivery(t, s, e.ID, defaultSubscriber); d.Status != "delivered" || d.Attempts != 1 {
		t.Fatalf("healthy subscriber: %+v", d)
	}
	if d := testDelivery(t, s, e.ID, "audit"); d.Status != "failed" || d.Attempts != maxAttempts {
		t.Fatalf("failed subscriber: %+v", d)
	}

	handler := api(s, "token")
	replayPath := "/events/evt-fanout/deliveries/audit/replay"
	results := make(chan int, 2)
	for range 2 {
		go func() {
			req := httptest.NewRequest(http.MethodPost, replayPath, strings.NewReader(`{"round":1}`))
			req.Header.Set("Authorization", "Bearer token")
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			results <- rec.Code
		}()
	}
	first, second := <-results, <-results
	if min(first, second) != 202 || max(first, second) != 409 {
		t.Fatalf("concurrent replays = %d, %d", first, second)
	}
	if worked, err := w.step(ctx); !worked || err != nil {
		t.Fatalf("replay worked = %v, error = %v", worked, err)
	}
	if d := testDelivery(t, s, e.ID, "audit"); d.Status != "delivered" || d.Round != 2 || d.Attempts != 1 {
		t.Fatalf("replayed subscriber: %+v", d)
	}
	history, err := s.history(ctx, e.ID, "audit")
	if err != nil || len(history) != maxAttempts+1 ||
		history[maxAttempts-1].Outcome != "failed" || history[maxAttempts-1].HTTPStatus == nil ||
		*history[maxAttempts-1].HTTPStatus != 503 || history[maxAttempts].Outcome != "delivered" {
		t.Fatalf("history: %+v, error = %v", history, err)
	}
	var effects, requests int
	err = s.db.QueryRow(ctx, `
		SELECT count(*), coalesce(sum(requests), 0) FROM demo_receipts
		WHERE event_id = $1 AND subscriber = 'audit'`, e.ID).Scan(&effects, &requests)
	if err != nil || effects != 1 || requests != maxAttempts+1 {
		t.Fatalf("effects = %d, requests = %d, error = %v", effects, requests, err)
	}
}

func TestMigratesExistingDatabase(t *testing.T) {
	s := testDB(t)
	ctx := t.Context()
	if _, err := s.db.Exec(ctx, initialSchema); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec(ctx, `
		INSERT INTO events VALUES ('old', 'example', '{}'), ('leased', 'example', '{}');
		INSERT INTO deliveries (event_id, status, attempts)
		VALUES ('old', 'delivered', 2), ('leased', 'sending', 1);
		INSERT INTO demo_receipts VALUES ('old', 2)`); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := migrate(ctx, s.db); err != nil {
			t.Fatal(err)
		}
	}
	if d := testDelivery(t, s, "old", defaultSubscriber); d.Round != 1 || d.Attempts != 2 || d.Status != "delivered" {
		t.Fatalf("old delivery: %+v", d)
	}
	j, err := s.claim(ctx)
	if err != nil || j.ID != "leased" || j.Attempt != 2 {
		t.Fatalf("recovered old delivery: %+v, error = %v", j, err)
	}
	history, err := s.history(ctx, "leased", defaultSubscriber)
	if err != nil || len(history) != 2 || history[0].Outcome != "lease_expired" {
		t.Fatalf("migrated lease history: %+v, error = %v", history, err)
	}
}

func TestEnqueueRollsBackWhenDeliveryInsertFails(t *testing.T) {
	s := testStore(t)
	ctx := t.Context()
	if _, err := s.db.Exec(ctx, `
		ALTER TABLE deliveries ADD CHECK (event_id <> 'evt-blocked')`); err != nil {
		t.Fatal(err)
	}
	e := event{ID: "evt-blocked", Type: "order.paid", Data: []byte(`{}`)}
	if err := s.enqueue(ctx, e); err == nil {
		t.Fatal("expected delivery insert to fail")
	}
	var exists bool
	err := s.db.QueryRow(ctx, "SELECT EXISTS (SELECT FROM events WHERE id = $1)", e.ID).Scan(&exists)
	if err != nil || exists {
		t.Fatalf("event exists = %v, error = %v", exists, err)
	}
}
