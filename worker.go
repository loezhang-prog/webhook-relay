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
	"time"
)

type worker struct {
	store
	client *http.Client
	target string
	secret string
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
	e, attempt, err := w.claim(ctx)
	if noRows(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}

	retry, err := w.send(ctx, e)
	if err == nil {
		return true, w.finish(ctx, e.ID, attempt, "delivered", 0, "")
	}
	if retry && attempt < maxAttempts {
		delay := time.Second << (attempt - 1)
		return true, w.finish(ctx, e.ID, attempt, "pending", delay, err.Error())
	}
	return true, w.finish(ctx, e.ID, attempt, "failed", 0, err.Error())
}

func (w worker) send(ctx context.Context, e event) (retry bool, err error) {
	body, err := json.Marshal(e)
	if err != nil {
		return false, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.target, bytes.NewReader(body))
	if err != nil {
		return false, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Webhook-Event-ID", e.ID)
	req.Header.Set("X-Webhook-Signature", signature(w.secret, body))
	resp, err := w.client.Do(req)
	if err != nil {
		if os.IsTimeout(err) {
			return true, errors.New("receiver request timed out")
		}
		return true, errors.New("receiver request failed")
	}
	resp.Body.Close()
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return false, nil
	}
	return resp.StatusCode == 408 || resp.StatusCode == 429 || resp.StatusCode >= 500,
		fmt.Errorf("receiver returned HTTP %d", resp.StatusCode)
}
