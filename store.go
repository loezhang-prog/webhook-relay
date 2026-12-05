package main

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	maxAttempts  = 5
	leaseSeconds = 15
)

var errEventConflict = errors.New("event ID already belongs to a different event")

type event struct {
	ID   string          `json:"id"`
	Type string          `json:"type"`
	Data json.RawMessage `json:"data"`
}

type delivery struct {
	ID        string  `json:"id"`
	Status    string  `json:"status"`
	Attempts  int     `json:"attempts"`
	LastError *string `json:"last_error,omitempty"`
}

type store struct{ db *pgxpool.Pool }

func (s store) enqueue(ctx context.Context, e event) error {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	// The predicate also handles competing submissions for the same ID.
	result, err := tx.Exec(ctx, `
		INSERT INTO events (id, kind, data) VALUES ($1, $2, $3::jsonb)
		ON CONFLICT (id) DO UPDATE SET kind = EXCLUDED.kind
		WHERE events.kind = EXCLUDED.kind AND events.data = EXCLUDED.data`,
		e.ID, e.Type, string(e.Data))
	if err != nil {
		return err
	}
	if result.RowsAffected() == 0 {
		return errEventConflict
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO deliveries (event_id) VALUES ($1) ON CONFLICT DO NOTHING`, e.ID); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (s store) status(ctx context.Context, id string) (delivery, error) {
	d := delivery{ID: id}
	err := s.db.QueryRow(ctx, `
		SELECT status, attempts, last_error FROM deliveries WHERE event_id = $1`, id,
	).Scan(&d.Status, &d.Attempts, &d.LastError)
	return d, err
}

func (s store) claim(ctx context.Context) (event, int, error) {
	var e event
	var attempt int
	err := s.db.QueryRow(ctx, `
		WITH candidate AS (
			SELECT event_id FROM deliveries
			WHERE status IN ('pending', 'sending') AND ready_at <= now() AND attempts < $2
			ORDER BY ready_at, event_id
			LIMIT 1 FOR UPDATE SKIP LOCKED
		)
		UPDATE deliveries AS d
		SET status = 'sending', attempts = d.attempts + 1,
		    ready_at = now() + make_interval(secs => $1::int)
		FROM candidate, events AS e
		WHERE d.event_id = candidate.event_id AND e.id = d.event_id
		RETURNING e.id, e.kind, e.data, d.attempts`, leaseSeconds, maxAttempts,
	).Scan(&e.ID, &e.Type, &e.Data, &attempt)
	return e, attempt, err
}

func (s store) finish(ctx context.Context, id string, attempt int, status string, delay time.Duration, reason string) error {
	// A worker that lost its lease cannot overwrite a newer attempt's state.
	_, err := s.db.Exec(ctx, `
		UPDATE deliveries SET status = $3, ready_at = now() + make_interval(secs => $4::int),
		                      last_error = NULLIF($5, '')
		WHERE event_id = $1 AND attempts = $2 AND status = 'sending' AND ready_at > now()`,
		id, attempt, status, int(delay/time.Second), reason)
	return err
}

func (s store) expire(ctx context.Context) error {
	_, err := s.db.Exec(ctx, `
		UPDATE deliveries SET status = 'failed', last_error = 'final attempt lease expired'
		WHERE status = 'sending' AND attempts >= $1 AND ready_at <= now()`, maxAttempts)
	return err
}

func noRows(err error) bool { return errors.Is(err, pgx.ErrNoRows) }
