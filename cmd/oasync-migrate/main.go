// Command oasync-migrate applies the PostgreSQL queue schema using DATABASE_URL.
package main

import (
	"context"
	"log"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/ooking/oasync"
)

func main() {
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		log.Fatal("DATABASE_URL is required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		log.Fatal("invalid database configuration")
	}
	defer pool.Close()
	var name string
	if err := pool.QueryRow(ctx, "SELECT current_database()").Scan(&name); err != nil {
		log.Fatal("database connection failed")
	}
	if err := oasync.PGX(pool).Migrate(ctx); err != nil {
		log.Fatalf("migration failed: %v", err)
	}
	log.Printf("queue migrations complete for %q", name)
}
