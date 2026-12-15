package oasync

import (
	"context"
	"crypto/rand"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
)

type sample struct{ Value int }

func (sample) Kind() string { return "test.example" }

func TestRegistryAndOptions(t *testing.T) {
	r := NewRegistry()
	handler := func(context.Context, *Execution[sample]) error { return nil }
	if err := Register(r, handler, 0); err != nil {
		t.Fatal(err)
	}
	if Register(r, handler, 0) == nil {
		t.Fatal("accepted duplicate handler")
	}
	if err := r.Every(time.Hour, sample{}, Options{}); err != nil {
		t.Fatal(err)
	}
	for _, o := range []Options{{Delay: time.Minute, ScheduledAt: time.Now()}, {MaxAttempts: -1}, {Priority: 5}, {UniqueFor: time.Millisecond}, {Metadata: []byte("null")}} {
		if _, err := o.insert(); err == nil {
			t.Fatalf("accepted invalid options %+v", o)
		}
	}
}

func TestPostgres(t *testing.T) {
	url := os.Getenv("OASYNC_TEST_URL")
	if url == "" {
		t.Skip("set OASYNC_TEST_URL for PostgreSQL tests")
	}
	for _, name := range []string{"pgx", "sql"} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			cfg, err := pgxpool.ParseConfig(url)
			if err != nil {
				t.Fatal("invalid test URL")
			}
			conn, err := pgx.ConnectConfig(ctx, cfg.ConnConfig.Copy())
			if err != nil {
				t.Fatal("test database unavailable")
			}
			defer conn.Close(context.Background())
			schema := "oasync_test_" + strings.ToLower(rand.Text())
			if _, err := conn.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
				t.Fatal(err)
			}
			defer func() {
				if _, err := conn.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE"); err != nil {
					t.Error(err)
				}
			}()
			cfg.ConnConfig.RuntimeParams["search_path"] = schema
			if name == "sql" {
				db := stdlib.OpenDB(*cfg.ConnConfig)
				defer db.Close()
				exercise(t, ctx, SQL(db))
			} else {
				pool, err := pgxpool.NewWithConfig(ctx, cfg)
				if err != nil {
					t.Fatal(err)
				}
				defer pool.Close()
				exercise(t, ctx, PGX(pool))
			}
		})
	}
}

func exercise[TX any](t *testing.T, ctx context.Context, d Driver[TX]) {
	for range 2 {
		if err := d.Migrate(ctx); err != nil {
			t.Fatal(err)
		}
	}
	r := NewRegistry()
	done := make(chan error, 1)
	err := Register(r, func(ctx context.Context, j *Execution[sample]) error {
		err := d.transaction(ctx, func(tx TX) error {
			if _, err := EnqueueChildTx(ctx, tx, sample{2}, Options{Queue: "deferred"}); err != nil {
				return err
			}
			return CompleteTx(ctx, tx, j)
		})
		done <- err
		return err
	}, 0)
	if err != nil {
		t.Fatal(err)
	}
	q, err := New(d, Config{Queues: map[string]int{"default": 1}}, r)
	if err != nil {
		t.Fatal(err)
	}
	rollback := errors.New("rollback")
	var id int64
	for _, commit := range []bool{false, true} {
		err = d.transaction(ctx, func(tx TX) error {
			var e error
			id, e = q.EnqueueTx(ctx, tx, sample{1}, Options{MaxAttempts: 3})
			if e != nil {
				return e
			}
			if !commit {
				return rollback
			}
			return nil
		})
		if !commit {
			if !errors.Is(err, rollback) {
				t.Fatal(err)
			}
			if _, err := q.Get(ctx, id); !errors.Is(err, ErrNotFound) {
				t.Fatal("rollback visibility", err)
			}
		} else if err != nil {
			t.Fatal(err)
		}
	}
	if err := q.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() {
		drain, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := q.Stop(drain); err != nil {
			t.Error(err)
		}
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	j, err := q.Get(ctx, id)
	if err != nil || j.State != "completed" || len(j.Args) == 0 {
		t.Fatal("completion", j, err)
	}
	list, err := q.List(ctx, Filter{Kind: sample{}.Kind(), Queue: "deferred"})
	if err != nil || len(list) != 1 || list[0].Args != nil {
		t.Fatal("list", list, err)
	}
	if err := q.Act(ctx, list[0].ID, Cancel); err != nil {
		t.Fatal(err)
	}
	stats, err := q.Stats(ctx)
	if err != nil || stats["cancelled"] != 1 {
		t.Fatal(stats, err)
	}
	if err := q.Act(ctx, list[0].ID, Retry); err != nil {
		t.Fatal(err)
	}
}
