package keys

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Pool is the app-server-side claim cache. It holds a batch of short_codes
// in memory and tops up by atomically deleting from available_keys.
//
// "Delete on claim" means a server crash leaks the in-memory remainder of
// the batch — acceptable per the design (62^7 keyspace).
type Pool struct {
	db        *pgxpool.Pool
	batchSize int

	mu   sync.Mutex
	keys []string
}

func NewPool(db *pgxpool.Pool, batchSize int) *Pool {
	return &Pool{db: db, batchSize: batchSize}
}

var ErrPoolEmpty = errors.New("KGS pool empty")

// Next returns one short code, refilling from the DB pool if needed.
func (p *Pool) Next(ctx context.Context) (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if len(p.keys) == 0 {
		if err := p.refillLocked(ctx); err != nil {
			return "", err
		}
	}
	code := p.keys[len(p.keys)-1]
	p.keys = p.keys[:len(p.keys)-1]
	return code, nil
}

func (p *Pool) refillLocked(ctx context.Context) error {
	// FOR UPDATE SKIP LOCKED + DELETE...RETURNING is the idiomatic
	// "claim a batch atomically without two servers grabbing the same row" trick.
	const q = `
        WITH claimed AS (
            SELECT short_code FROM available_keys
            ORDER BY short_code
            LIMIT $1
            FOR UPDATE SKIP LOCKED
        )
        DELETE FROM available_keys
        WHERE short_code IN (SELECT short_code FROM claimed)
        RETURNING short_code
    `
	rows, err := p.db.Query(ctx, q, p.batchSize)
	if err != nil {
		return fmt.Errorf("claim batch: %w", err)
	}
	defer rows.Close()

	out := make([]string, 0, p.batchSize)
	for rows.Next() {
		var code string
		if err := rows.Scan(&code); err != nil {
			return err
		}
		out = append(out, code)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(out) == 0 {
		return ErrPoolEmpty
	}
	p.keys = out
	return nil
}
