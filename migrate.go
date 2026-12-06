package main

import (
	"context"
	_ "embed"

	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed schema.sql
var initialSchema string

//go:embed migration_v020.sql
var subscriptionMigration string

func migrate(ctx context.Context, db *pgxpool.Pool) error {
	tx, err := db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `
		SELECT pg_advisory_xact_lock(hashtextextended(current_schema(), 34221));
		CREATE TABLE IF NOT EXISTS relay_schema_version (version int PRIMARY KEY)`); err != nil {
		return err
	}
	var hasEvents, upgraded bool
	if err := tx.QueryRow(ctx, `
		SELECT to_regclass(format('%I.events', current_schema())) IS NOT NULL,
		       EXISTS (SELECT FROM relay_schema_version WHERE version = 2)`,
	).Scan(&hasEvents, &upgraded); err != nil {
		return err
	}
	if !hasEvents {
		if _, err := tx.Exec(ctx, initialSchema); err != nil {
			return err
		}
	}
	if !upgraded {
		if _, err := tx.Exec(ctx, subscriptionMigration); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "INSERT INTO relay_schema_version VALUES (2)"); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}
