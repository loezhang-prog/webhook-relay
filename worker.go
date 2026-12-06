package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"sync"
	"time"
)

type worker struct {
	store
	client      *http.Client
	subscribers map[string]subscriber
}

func (w worker) start(ctx context.Context, count int) <-chan struct{} {
	var group sync.WaitGroup
	for range count {
		group.Go(func() { w.run(ctx) })
	}
	done := make(chan struct{})
	go func() {
		group.Wait()
		close(done)
	}()
	return done
}

func (w worker) run(ctx context.Context) {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()

	for ctx.Err() == nil {
		worked, err := w.step(ctx)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			log.Printf("worker: %v", err)
		} else if worked {
			continue
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			return
		}
	}
}

func (w worker) step(ctx context.Context) (bool, error) {
	if err := w.expire(ctx); err != nil {
		return false, err
	}
	j, err := w.claim(ctx)
	if noRows(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}

	httpStatus, retry, err := w.send(ctx, j)
	if err == nil {
		return true, w.finish(ctx, j, "delivered", 0, httpStatus, "")
	}
	if retry && j.Attempt < maxAttempts {
		delay := time.Second << (j.Attempt - 1)
		return true, w.finish(ctx, j, "pending", delay, httpStatus, err.Error())
	}
	return true, w.finish(ctx, j, "failed", 0, httpStatus, err.Error())
}

func (w worker) send(ctx context.Context, j job) (httpStatus int, retry bool, err error) {
	target, ok := w.subscribers[j.Subscriber]
	if !ok {
		return 0, false, errors.New("subscriber is not configured")
	}
	body, err := json.Marshal(j.event)
	if err != nil {
		return 0, false, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target.URL, bytes.NewReader(body))
	if err != nil {
		return 0, false, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Webhook-Event-ID", j.ID)
	req.Header.Set("X-Webhook-Subscriber", j.Subscriber)
	req.Header.Set("X-Webhook-Signature", signature(target.Secret, body))
	resp, err := w.client.Do(req)
	if err != nil {
		if os.IsTimeout(err) {
			return 0, true, errors.New("receiver request timed out")
		}
		return 0, true, errors.New("receiver request failed")
	}
	resp.Body.Close()
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return resp.StatusCode, false, nil
	}
	return resp.StatusCode, resp.StatusCode == 408 || resp.StatusCode == 429 || resp.StatusCode >= 500,
		fmt.Errorf("receiver returned HTTP %d", resp.StatusCode)
}
