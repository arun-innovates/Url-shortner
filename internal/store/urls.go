package store

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	ErrNotFound       = errors.New("short code not found")
	ErrAliasTaken     = errors.New("alias already in use")
	ErrExpired        = errors.New("short code expired")
)

type URL struct {
	ShortCode string
	LongURL   string
	CreatedAt time.Time
	ExpiresAt *time.Time
	UserID    *int64
}

type URLs struct {
	db *pgxpool.Pool
}

func NewURLs(db *pgxpool.Pool) *URLs {
	return &URLs{db: db}
}

// Insert writes a new short_code -> long_url mapping.
// Returns ErrAliasTaken if the short_code is already used (custom alias collision).
func (s *URLs) Insert(ctx context.Context, u URL) error {
	const q = `
        INSERT INTO urls (short_code, long_url, expires_at, user_id)
        VALUES ($1, $2, $3, $4)
    `
	_, err := s.db.Exec(ctx, q, u.ShortCode, u.LongURL, u.ExpiresAt, u.UserID)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return ErrAliasTaken
		}
		return err
	}
	return nil
}

// Lookup returns the long_url for a short_code, honoring expires_at.
// Returns expiresAt so callers can shrink cache TTLs accordingly.
func (s *URLs) Lookup(ctx context.Context, shortCode string) (string, *time.Time, error) {
	const q = `
        SELECT long_url, expires_at
        FROM urls
        WHERE short_code = $1
    `
	var longURL string
	var expiresAt *time.Time
	err := s.db.QueryRow(ctx, q, shortCode).Scan(&longURL, &expiresAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil, ErrNotFound
	}
	if err != nil {
		return "", nil, err
	}
	if expiresAt != nil && time.Now().After(*expiresAt) {
		return "", nil, ErrExpired
	}
	return longURL, expiresAt, nil
}

// IncrementClicks bulk-increments click counters using a single SQL statement
// driven by parallel arrays. Called by the click consumer after batching.
func (s *URLs) IncrementClicks(ctx context.Context, counts map[string]int64) error {
	if len(counts) == 0 {
		return nil
	}
	codes := make([]string, 0, len(counts))
	deltas := make([]int64, 0, len(counts))
	for c, d := range counts {
		codes = append(codes, c)
		deltas = append(deltas, d)
	}
	const q = `
        UPDATE urls
        SET click_count = click_count + data.delta
        FROM (SELECT unnest($1::text[]) AS short_code, unnest($2::bigint[]) AS delta) AS data
        WHERE urls.short_code = data.short_code
    `
	_, err := s.db.Exec(ctx, q, codes, deltas)
	return err
}
