// Package oasync provides typed PostgreSQL jobs backed by River.
// Applications own their connection pools, task definitions and business logic.
package oasync

import (
	"context"
	"database/sql"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river/riverdriver"
	"github.com/riverqueue/river/riverdriver/riverdatabasesql"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivermigrate"
)

type rows interface {
	Next() bool
	Scan(...any) error
	Err() error
}

// Driver binds a connection pool to its transaction type. Construct with PGX or SQL.
type Driver[TX any] struct {
	backend     riverdriver.Driver[TX]
	poll        bool
	query       func(context.Context, string, ...any) (rows, func(), error)
	transaction func(context.Context, func(TX) error) error
}

// PGX uses LISTEN/NOTIFY on a session-capable connection pool.
func PGX(pool *pgxpool.Pool) Driver[pgx.Tx] {
	if pool == nil {
		return Driver[pgx.Tx]{}
	}
	return Driver[pgx.Tx]{
		backend: riverpgxv5.New(pool),
		query: func(ctx context.Context, s string, args ...any) (rows, func(), error) {
			r, err := pool.Query(ctx, s, args...)
			if err != nil {
				return nil, nil, err
			}
			return r, r.Close, nil
		},
		transaction: func(ctx context.Context, f func(pgx.Tx) error) error { return pgx.BeginFunc(ctx, pool, f) },
	}
}

// SQL uses polling and accepts PostgreSQL pools managed by database/sql.
func SQL(db *sql.DB) Driver[*sql.Tx] {
	if db == nil {
		return Driver[*sql.Tx]{}
	}
	return Driver[*sql.Tx]{
		backend: riverdatabasesql.New(db), poll: true,
		query: func(ctx context.Context, s string, args ...any) (rows, func(), error) {
			r, err := db.QueryContext(ctx, s, args...)
			if err != nil {
				return nil, nil, err
			}
			return r, func() { _ = r.Close() }, nil
		},
		transaction: func(ctx context.Context, f func(*sql.Tx) error) error {
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				return err
			}
			defer tx.Rollback()
			if err := f(tx); err != nil {
				return err
			}
			return tx.Commit()
		},
	}
}

var errDriver = errors.New("oasync: a PostgreSQL pool is required")

// Migrate applies only outstanding River migrations. Run separately from Start.
func (d Driver[TX]) Migrate(ctx context.Context) error {
	if d.backend == nil {
		return errDriver
	}
	m, err := rivermigrate.New(d.backend, nil)
	if err != nil {
		return err
	}
	_, err = m.Migrate(ctx, rivermigrate.DirectionUp, nil)
	return err
}
