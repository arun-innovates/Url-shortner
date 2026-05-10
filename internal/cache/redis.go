package cache

import (
	"context"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"
)

var ErrMiss = errors.New("cache miss")

type Cache struct {
	rdb *redis.Client
	ttl time.Duration
}

func New(addr string, ttl time.Duration) *Cache {
	return &Cache{
		rdb: redis.NewClient(&redis.Options{Addr: addr}),
		ttl: ttl,
	}
}

func (c *Cache) key(shortCode string) string {
	return "u:" + shortCode
}

func (c *Cache) Get(ctx context.Context, shortCode string) (string, error) {
	v, err := c.rdb.Get(ctx, c.key(shortCode)).Result()
	if errors.Is(err, redis.Nil) {
		return "", ErrMiss
	}
	if err != nil {
		return "", err
	}
	return v, nil
}

func (c *Cache) Set(ctx context.Context, shortCode, longURL string) error {
	return c.rdb.Set(ctx, c.key(shortCode), longURL, c.ttl).Err()
}

// SetWithExpiry caches with a TTL bounded by the URL's own expiry.
// Without this, a URL with a 1-hour DB expires_at could keep serving
// from a 24-hour cache entry well after the DB lookup would 404.
func (c *Cache) SetWithExpiry(ctx context.Context, shortCode, longURL string, expiresAt time.Time) error {
	ttl := c.ttl
	if d := time.Until(expiresAt); d < ttl {
		if d <= 0 {
			return nil // already expired, nothing to cache
		}
		ttl = d
	}
	return c.rdb.Set(ctx, c.key(shortCode), longURL, ttl).Err()
}

// SetNegative caches "this code does not exist" briefly to absorb 404 storms.
func (c *Cache) SetNegative(ctx context.Context, shortCode string) error {
	return c.rdb.Set(ctx, c.key(shortCode), "", time.Minute).Err()
}

func (c *Cache) Close() error {
	return c.rdb.Close()
}
