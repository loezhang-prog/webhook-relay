package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"
	"time"
)

func TestDeliveryPerformance(t *testing.T) {
	if os.Getenv("RELAY_BENCH") != "1" {
		t.Skip("set RELAY_BENCH=1 to run the PostgreSQL delivery performance test")
	}
	const events = 256
	const destinations = 2
	const total = events * destinations
	for _, count := range []int{1, 4, 8} {
		t.Run(fmt.Sprintf("workers-%d", count), func(t *testing.T) {
			s := testStore(t)
			s.subscribers = []string{"audit", defaultSubscriber}
			ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
			defer cancel()
			for i := range events {
				e := event{ID: fmt.Sprintf("perf-%04d", i), Type: "order.paid", Data: []byte(`{"order_id":42}`)}
				if err := s.enqueue(ctx, e); err != nil {
					t.Fatal(err)
				}
			}
			var received, active, peak atomic.Int32
			receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				current := active.Add(1)
				defer active.Add(-1)
				for previous := peak.Load(); current > previous && !peak.CompareAndSwap(previous, current); previous = peak.Load() {
				}
				time.Sleep(10 * time.Millisecond)
				received.Add(1)
				w.WriteHeader(http.StatusNoContent)
			}))
			defer receiver.Close()
			target := subscriber{URL: receiver.URL, Secret: "bench-local"}
			w := worker{store: s, client: receiver.Client(), subscribers: map[string]subscriber{
				defaultSubscriber: target, "audit": target,
			}}

			var start time.Time
			if err := s.db.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&start); err != nil {
				t.Fatal(err)
			}
			done := w.start(ctx, count)
			defer func() { cancel(); <-done }()
			waitForCount(t, ctx, s, "SELECT count(*) FROM deliveries WHERE status = 'delivered'", total)
			var elapsed, backlogP95, attemptP95 float64
			var records int
			err := s.db.QueryRow(ctx, `
				SELECT extract(epoch FROM max(finished_at) - $1::timestamptz),
				       percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM finished_at - $1::timestamptz)),
				       percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM finished_at - started_at)),
				       count(*)
				FROM delivery_attempts WHERE outcome = 'delivered'`, start,
			).Scan(&elapsed, &backlogP95, &attemptP95, &records)
			if err != nil || elapsed <= 0 || records != total || received.Load() != total || peak.Load() != int32(count) {
				t.Fatalf("elapsed=%.3f recorded=%d received=%d peak=%d err=%v", elapsed, records, received.Load(), peak.Load(), err)
			}
			t.Logf("workers=%d deliveries=%d peak_http=%d elapsed=%.3fs rate=%.1f/s backlog_p95=%.1fms attempt_p95=%.1fms",
				count, total, peak.Load(), elapsed, total/elapsed, backlogP95*1000, attemptP95*1000)
		})
	}
}

func TestWorkerRecoveryPerformance(t *testing.T) {
	if os.Getenv("RELAY_BENCH") != "1" {
		t.Skip("set RELAY_BENCH=1 to run the lease recovery performance test")
	}
	s := testStore(t)
	ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
	defer cancel()
	receiver := httptest.NewServer(demo(s, defaultSubscriber, "recovery-key", 25*time.Second, false))
	defer receiver.Close()
	w := worker{store: s, client: &http.Client{Timeout: 5 * time.Second}, subscribers: map[string]subscriber{
		defaultSubscriber: {URL: receiver.URL + "/webhook", Secret: "recovery-key"},
	}}
	e := event{ID: "crash-recovery", Type: "order.paid", Data: []byte(`{}`)}
	if err := s.enqueue(ctx, e); err != nil {
		t.Fatal(err)
	}
	firstCtx, stopFirst := context.WithCancel(ctx)
	firstDone := w.start(firstCtx, 1)
	defer func() { stopFirst(); <-firstDone }()
	waitForCount(t, ctx, s, "SELECT count(*) FROM demo_receipts", 1)
	stopFirst()
	stoppedAt := time.Now()
	<-firstDone
	if d := testDelivery(t, s, e.ID, defaultSubscriber); d.Status != "sending" || d.Attempts != 1 {
		t.Fatalf("lease after interruption: %+v", d)
	}
	done := w.start(ctx, 1)
	defer func() { cancel(); <-done }()
	waitForCount(t, ctx, s, "SELECT count(*) FROM deliveries WHERE status = 'delivered'", 1)
	recovery := time.Since(stoppedAt)
	history, err := s.history(ctx, e.ID, defaultSubscriber)
	if err != nil || len(history) != 2 || history[0].Outcome != "lease_expired" || history[1].Outcome != "delivered" {
		t.Fatalf("history: %+v, err=%v", history, err)
	}
	var effects, requests int
	err = s.db.QueryRow(ctx, "SELECT count(*), coalesce(sum(requests), 0) FROM demo_receipts").Scan(&effects, &requests)
	if err != nil || effects != 1 || requests != 2 {
		t.Fatalf("effects=%d requests=%d err=%v", effects, requests, err)
	}
	t.Logf("lease=%ds recovery=%.3fs requests=%d effects=%d", leaseSeconds, recovery.Seconds(), requests, effects)
}

func waitForCount(t *testing.T, ctx context.Context, s store, query string, want int) {
	t.Helper()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		var count int
		if err := s.db.QueryRow(ctx, query).Scan(&count); err != nil {
			t.Fatal(err)
		}
		if count == want {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("count=%d want %d: %v", count, want, ctx.Err())
		case <-ticker.C:
		}
	}
}
