package main

import (
	"context"
	"log"
	"os/signal"
	"syscall"
	"time"

	"github.com/arun/url-shortner/internal/config"
	"github.com/arun/url-shortner/internal/db"
	"github.com/arun/url-shortner/internal/keys"
	"github.com/jackc/pgx/v5/pgxpool"
)

// KGS: pre-generates short codes and tops up the available_keys pool.
//
// Loop: every PoolCheckInterval, count available_keys. If below LowWatermark,
// generate codes until we hit HighWatermark. Inserts use ON CONFLICT DO NOTHING
// because random base62 codes will rarely collide but we don't want a single
// collision to abort the batch.
func main() {
	cfg := config.Load()
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	pool, err := db.Connect(ctx, cfg.PostgresDSN)
	if err != nil {
		log.Fatalf("db connect: %v", err)
	}
	defer pool.Close()

	log.Printf("kgs running: low=%d high=%d interval=%s",
		cfg.PoolLowWatermark, cfg.PoolHighWatermark, cfg.PoolCheckInterval)

	tick := time.NewTicker(cfg.PoolCheckInterval)
	defer tick.Stop()

	// Run an immediate check on startup so a fresh DB doesn't wait one interval.
	refill(ctx, pool, cfg.PoolLowWatermark, cfg.PoolHighWatermark)

	for {
		select {
		case <-ctx.Done():
			log.Println("kgs shutting down")
			return
		case <-tick.C:
			refill(ctx, pool, cfg.PoolLowWatermark, cfg.PoolHighWatermark)
		}
	}
}

func refill(ctx context.Context, pool *pgxpool.Pool, low, high int) {
	var depth int
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM available_keys`).Scan(&depth); err != nil {
		log.Printf("count available_keys: %v", err)
		return
	}
	if depth >= low {
		return
	}

	target := high - depth
	log.Printf("pool depth=%d below low=%d; generating %d codes", depth, low, target)

	const chunk = 500
	inserted := 0
	for inserted < target {
		batch := chunk
		if remaining := target - inserted; remaining < batch {
			batch = remaining
		}
		n, err := generateAndInsert(ctx, pool, batch)
		if err != nil {
			log.Printf("generate batch: %v", err)
			return
		}
		inserted += n
	}
	log.Printf("kgs inserted %d new codes (depth now ~%d)", inserted, depth+inserted)
}

func generateAndInsert(ctx context.Context, pool *pgxpool.Pool, n int) (int, error) {
	codes := make([]string, 0, n)
	seen := make(map[string]struct{}, n)
	for len(codes) < n {
		c, err := keys.Random()
		if err != nil {
			return 0, err
		}
		if _, dup := seen[c]; dup {
			continue
		}
		seen[c] = struct{}{}
		codes = append(codes, c)
	}

	const q = `
        INSERT INTO available_keys (short_code)
        SELECT unnest($1::text[])
        ON CONFLICT (short_code) DO NOTHING
    `
	tag, err := pool.Exec(ctx, q, codes)
	if err != nil {
		return 0, err
	}
	return int(tag.RowsAffected()), nil
}
