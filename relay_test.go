package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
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
	sql, err := os.ReadFile("schema.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, string(sql)); err != nil {
		t.Fatal(err)
	}
	return store{db: db}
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

	receiver := httptest.NewServer(demo(s, "test-secret", 3*time.Second))
	defer receiver.Close()
	w := worker{
		store: s, client: &http.Client{Timeout: time.Second},
		target: receiver.URL + "/webhook", secret: "test-secret",
	}
	if worked, err := w.step(ctx); !worked || err != nil {
		t.Fatalf("first step worked = %v, error = %v", worked, err)
	}
	d, err := s.status(ctx, "evt-1")
	if err != nil || d.Status != "pending" || d.Attempts != 1 ||
		d.LastError == nil || *d.LastError != "receiver request timed out" {
		t.Fatalf("status after timeout: %+v, error = %v", d, err)
	}
	if worked, err := w.step(ctx); worked || err != nil {
		t.Fatalf("step before backoff elapsed worked = %v, error = %v", worked, err)
	}
	time.Sleep(time.Second)
	if worked, err := w.step(ctx); !worked || err != nil {
		t.Fatalf("retry worked = %v, error = %v", worked, err)
	}
	submit(`{"id":"evt-1","type":"order.paid","data":{"order_id":42}}`, 202)
	d, err = s.status(ctx, "evt-1")
	if err != nil || d.Status != "delivered" || d.Attempts != 2 || d.LastError != nil {
		t.Fatalf("status after retry: %+v, error = %v", d, err)
	}
	var effects, requests int
	err = s.db.QueryRow(ctx, `
		SELECT count(*), coalesce(sum(requests), 0)
		FROM demo_receipts WHERE event_id = 'evt-1'`,
	).Scan(&effects, &requests)
	if err != nil || effects != 1 || requests != 2 {
		t.Fatalf("effects = %d, requests = %d, error = %v", effects, requests, err)
	}
}

func TestExpiredLeaseAndStaleWorker(t *testing.T) {
	s := testStore(t)
	ctx := t.Context()
	e := event{ID: "evt-lease", Type: "order.paid", Data: []byte(`{}`)}
	if err := s.enqueue(ctx, e); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= maxAttempts; i++ {
		claimed, attempt, err := s.claim(ctx)
		if err != nil || claimed.ID != e.ID || attempt != i {
			t.Fatalf("claim %d: event = %q, attempt = %d, error = %v", i, claimed.ID, attempt, err)
		}
		if _, _, err := s.claim(ctx); !noRows(err) {
			t.Fatalf("claim during live lease: %v", err)
		}
		if i > 1 {
			if err := s.finish(ctx, e.ID, i-1, "delivered", 0, ""); err != nil {
				t.Fatal(err)
			}
			d, err := s.status(ctx, e.ID)
			if err != nil || d.Status != "sending" {
				t.Fatalf("stale worker changed state: %+v, error = %v", d, err)
			}
		}
		if _, err := s.db.Exec(ctx, "UPDATE deliveries SET ready_at = now()"); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := s.claim(ctx); !noRows(err) {
		t.Fatalf("claim after exhaustion: %v", err)
	}
	if err := s.expire(ctx); err != nil {
		t.Fatal(err)
	}
	d, err := s.status(ctx, e.ID)
	if err != nil || d.Status != "failed" || d.Attempts != maxAttempts {
		t.Fatalf("final state: %+v, error = %v", d, err)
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
