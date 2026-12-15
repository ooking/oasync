// Run against an isolated example database after applying migrations.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/ooking/oasync"
)

type Greeting struct {
	Name string `json:"name"`
}

func (Greeting) Kind() string { return "example.greeting" }

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}
func run() (err error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		return errors.New("DATABASE_URL is required")
	}
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		return errors.New("invalid database configuration")
	}
	defer pool.Close()
	r := oasync.NewRegistry()
	done := make(chan int64, 1)
	if err := oasync.Register(r, func(ctx context.Context, j *oasync.Execution[Greeting]) error {
		fmt.Printf("Hello, %s!\n", j.Args.Name)
		select {
		case done <- j.ID:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}, 5*time.Second); err != nil {
		return err
	}
	q, err := oasync.New(oasync.PGX(pool), oasync.Config{Queues: map[string]int{"example": 1}}, r)
	if err != nil {
		return err
	}
	if err = q.Start(ctx); err != nil {
		return err
	}
	defer func() {
		drain, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		err = errors.Join(err, q.Stop(drain))
	}()
	id, err := q.Enqueue(ctx, Greeting{Name: "World"}, oasync.Options{Queue: "example", MaxAttempts: 3})
	if err != nil {
		return err
	}
	for {
		select {
		case got := <-done:
			if got == id {
				return nil
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}
