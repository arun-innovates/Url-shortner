package config

import (
	"os"
	"strconv"
	"time"
)

type Config struct {
	HTTPAddr        string
	BaseURL         string
	PostgresDSN     string
	RedisAddr       string
	KafkaBrokers    []string
	KafkaClickTopic string

	// KGS / pool tuning
	PoolBatchSize     int           // app server claims this many at once
	PoolLowWatermark  int           // KGS refills below this
	PoolHighWatermark int           // KGS stops refilling above this
	PoolCheckInterval time.Duration // how often KGS polls pool depth

	// Cache
	CacheTTL time.Duration

	// Click consumer
	ClickFlushInterval time.Duration
	ClickFlushSize     int
}

func Load() Config {
	return Config{
		HTTPAddr:           getenv("HTTP_ADDR", ":8080"),
		BaseURL:            getenv("BASE_URL", "http://localhost:8080"),
		PostgresDSN:        getenv("POSTGRES_DSN", "postgres://shortener:shortener@postgres:5432/shortener?sslmode=disable"),
		RedisAddr:          getenv("REDIS_ADDR", "redis:6379"),
		KafkaBrokers:       []string{getenv("KAFKA_BROKER", "kafka:9092")},
		KafkaClickTopic:    getenv("KAFKA_CLICK_TOPIC", "url.clicks"),
		PoolBatchSize:      getenvInt("POOL_BATCH_SIZE", 1000),
		PoolLowWatermark:   getenvInt("POOL_LOW_WATERMARK", 50_000),
		PoolHighWatermark:  getenvInt("POOL_HIGH_WATERMARK", 100_000),
		PoolCheckInterval:  getenvDuration("POOL_CHECK_INTERVAL", 5*time.Second),
		CacheTTL:           getenvDuration("CACHE_TTL", 24*time.Hour),
		ClickFlushInterval: getenvDuration("CLICK_FLUSH_INTERVAL", 2*time.Second),
		ClickFlushSize:     getenvInt("CLICK_FLUSH_SIZE", 500),
	}
}

func getenv(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func getenvInt(k string, def int) int {
	if v := os.Getenv(k); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

func getenvDuration(k string, def time.Duration) time.Duration {
	if v := os.Getenv(k); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return def
}
