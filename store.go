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

var (
	errEventConflict  = errors.New("event ID already belongs to a different event")
	errReplayConflict = errors.New("only the current failed round can be replayed")
)

type event struct {
	ID   string          `json:"id"`
	Type string          `json:"type"`
	Data json.RawMessage `json:"data"`
}

type delivery struct {
	ID         string  `json:"id"`
	Subscriber string  `json:"subscriber"`
	Round      int     `json:"round"`
	Status     string  `json:"status"`
	Attempts   int     `json:"attempts"`
	LastError  *string `json:"last_error,omitempty"`
}

type job struct {
	event
	Subscriber string
	Round      int
	Attempt    int
}

type attemptRecord struct {
	Round      int        `json:"round"`
	Number     int        `json:"number"`
	StartedAt  time.Time  `json:"started_at"`
	FinishedAt *time.Time `json:"finished_at,omitempty"`
	Outcome    string     `json:"outcome"`
	HTTPStatus *int       `json:"http_status,omitempty"`
	Error      *string    `json:"error,omitempty"`
}

type store struct {
	db          *pgxpool.Pool
	subscribers []string
}

func (s store) enqueue(ctx context.Context, e event) error {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	result, err := tx.Exec(ctx, `
		INSERT INTO events (id, kind, data) VALUES ($1, $2, $3::jsonb)
		ON CONFLICT (id) DO NOTHING`,
		e.ID, e.Type, string(e.Data))
	if err != nil {
		return err
	}
	if result.RowsAffected() == 0 {
		// The next statement sees the winning insert after a concurrent conflict.
		var identical bool
		err := tx.QueryRow(ctx, `
			SELECT kind = $2 AND data = $3::jsonb FROM events WHERE id = $1`,
			e.ID, e.Type, string(e.Data),
		).Scan(&identical)
		if err != nil {
			return err
		}
		if !identical {
			return errEventConflict
		}
		return tx.Commit(ctx)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO deliveries (event_id, subscriber)
		SELECT $1, subscriber FROM unnest($2::text[]) AS subscriber`, e.ID, s.subscribers); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (s store) deliveries(ctx context.Context, id string) ([]delivery, error) {
	rows, err := s.db.Query(ctx, `
		SELECT event_id, subscriber, round, status, attempts, last_error
		FROM deliveries WHERE event_id = $1 ORDER BY subscriber`, id)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[delivery])
}

func (s store) replay(ctx context.Context, id, subscriber string, round int) (delivery, error) {
	d := delivery{ID: id, Subscriber: subscriber}
	err := s.db.QueryRow(ctx, `
		UPDATE deliveries SET status = 'pending', round = round + 1, attempts = 0,
		                      ready_at = now(), last_error = NULL
		WHERE event_id = $1 AND subscriber = $2 AND round = $3 AND status = 'failed'
		RETURNING round, status, attempts`, id, subscriber, round,
	).Scan(&d.Round, &d.Status, &d.Attempts)
	if !noRows(err) {
		return d, err
	}
	if err := s.deliveryExists(ctx, id, subscriber); err != nil {
		return d, err
	}
	return d, errReplayConflict
}

func (s store) deliveryExists(ctx context.Context, id, subscriber string) error {
	var found int
	return s.db.QueryRow(ctx, "SELECT 1 FROM deliveries WHERE event_id = $1 AND subscriber = $2", id, subscriber).Scan(&found)
}

func (s store) history(ctx context.Context, id, subscriber string) ([]attemptRecord, error) {
	rows, err := s.db.Query(ctx, `
		SELECT round, number, started_at, finished_at, outcome, http_status, error
		FROM delivery_attempts WHERE event_id = $1 AND subscriber = $2 ORDER BY round, number`, id, subscriber)
	if err != nil {
		return nil, err
	}
	history, err := pgx.CollectRows(rows, pgx.RowToStructByPos[attemptRecord])
	if err == nil && len(history) == 0 {
		err = s.deliveryExists(ctx, id, subscriber)
	}
	return history, err
}

func (s store) claim(ctx context.Context) (job, error) {
	var j job
	err := s.db.QueryRow(ctx, `
		WITH candidate AS (
			SELECT event_id, subscriber, round, attempts, status FROM deliveries
			WHERE status IN ('pending', 'sending') AND ready_at <= now() AND attempts < $2
			ORDER BY ready_at, event_id, subscriber
			LIMIT 1 FOR UPDATE SKIP LOCKED
		), expired AS (
			UPDATE delivery_attempts AS a
			SET finished_at = now(), outcome = 'lease_expired', error = 'attempt lease expired'
			FROM candidate AS c
			WHERE c.status = 'sending' AND (a.event_id, a.subscriber, a.round, a.number) =
			      (c.event_id, c.subscriber, c.round, c.attempts)
		), claimed AS (
			UPDATE deliveries AS d
			SET status = 'sending', attempts = d.attempts + 1,
			    ready_at = now() + make_interval(secs => $1::int)
			FROM candidate AS c
			WHERE (d.event_id, d.subscriber) = (c.event_id, c.subscriber)
			RETURNING d.event_id, d.subscriber, d.round, d.attempts
		), recorded AS (
			INSERT INTO delivery_attempts (event_id, subscriber, round, number, started_at, outcome)
			SELECT event_id, subscriber, round, attempts, now(), 'sending' FROM claimed
			RETURNING event_id, subscriber, round, number
		)
		SELECT e.id, e.kind, e.data, r.subscriber, r.round, r.number
		FROM recorded AS r JOIN events AS e ON e.id = r.event_id`, leaseSeconds, maxAttempts,
	).Scan(&j.ID, &j.Type, &j.Data, &j.Subscriber, &j.Round, &j.Attempt)
	return j, err
}

func (s store) finish(ctx context.Context, j job, status string, delay time.Duration, httpStatus int, reason string) error {
	// Only the worker holding this round and attempt can finish it.
	_, err := s.db.Exec(ctx, `
		WITH finished AS (
			UPDATE deliveries
			SET status = $5, ready_at = now() + make_interval(secs => $6::int),
			    last_error = NULLIF($8, '')
			WHERE (event_id, subscriber, round, attempts) = ($1, $2, $3, $4)
			      AND status = 'sending' AND ready_at > clock_timestamp()
			RETURNING event_id, subscriber, round, attempts
		)
		UPDATE delivery_attempts AS a
		SET finished_at = clock_timestamp(), outcome = CASE WHEN $5 = 'pending' THEN 'retry' ELSE $5 END,
		    http_status = NULLIF($7::int, 0), error = NULLIF($8, '')
		FROM finished AS f
		WHERE (a.event_id, a.subscriber, a.round, a.number) = (f.event_id, f.subscriber, f.round, f.attempts)`,
		j.ID, j.Subscriber, j.Round, j.Attempt, status, int(delay/time.Second), httpStatus, reason)
	return err
}

func (s store) expire(ctx context.Context) error {
	_, err := s.db.Exec(ctx, `
		WITH candidate AS (
			SELECT event_id, subscriber FROM deliveries
			WHERE status = 'sending' AND attempts >= $1 AND ready_at <= now()
			ORDER BY ready_at, event_id, subscriber
			LIMIT 32 FOR UPDATE SKIP LOCKED
		), expired AS (
			UPDATE deliveries AS d
			SET status = 'failed', last_error = 'final attempt lease expired'
			FROM candidate AS c
			WHERE (d.event_id, d.subscriber) = (c.event_id, c.subscriber)
			RETURNING d.event_id, d.subscriber, d.round, d.attempts
		)
		UPDATE delivery_attempts AS a
		SET finished_at = now(), outcome = 'lease_expired', error = 'final attempt lease expired'
		FROM expired AS e
		WHERE (a.event_id, a.subscriber, a.round, a.number) = (e.event_id, e.subscriber, e.round, e.attempts)`, maxAttempts)
	return err
}

func noRows(err error) bool { return errors.Is(err, pgx.ErrNoRows) }
