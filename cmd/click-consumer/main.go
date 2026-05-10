package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"os/signal"
	"syscall"
	"time"

	"github.com/arun/url-shortner/internal/config"
	"github.com/arun/url-shortner/internal/db"
	"github.com/arun/url-shortner/internal/kafka"
	"github.com/arun/url-shortner/internal/store"
	kafkago "github.com/segmentio/kafka-go"
)

// click-consumer: reads click events from Kafka and pre-aggregates them
// before writing to Postgres.
//
// Why pre-aggregate? At 3K writes/sec a viral URL would generate one UPDATE
// per click. We collapse N clicks per (short_code) into one UPDATE so the
// write rate to Postgres is bounded by distinct codes per flush window,
// not raw click QPS. This is exactly the "pre-aggregate before DW write"
// step the README mentions.
func main() {
	cfg := config.Load()
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	pool, err := db.Connect(ctx, cfg.PostgresDSN)
	if err != nil {
		log.Fatalf("db connect: %v", err)
	}
	defer pool.Close()

	urls := store.NewURLs(pool)

	consumer := kafka.NewConsumer(cfg.KafkaBrokers, cfg.KafkaClickTopic, "click-consumer")
	defer consumer.Close()

	log.Printf("click-consumer running: topic=%s flush=%s/%d",
		cfg.KafkaClickTopic, cfg.ClickFlushInterval, cfg.ClickFlushSize)

	counts := make(map[string]int64)
	pending := make([]kafkago.Message, 0, cfg.ClickFlushSize)

	flushTimer := time.NewTimer(cfg.ClickFlushInterval)
	defer flushTimer.Stop()

	flush := func() {
		if len(pending) == 0 {
			return
		}
		if err := urls.IncrementClicks(ctx, counts); err != nil {
			log.Printf("IncrementClicks: %v", err)
			// Don't commit on failure — consumer will replay on restart.
			return
		}
		if err := consumer.CommitMessages(ctx, pending...); err != nil {
			log.Printf("CommitMessages: %v", err)
			return
		}
		log.Printf("flushed %d clicks across %d codes", len(pending), len(counts))
		counts = make(map[string]int64)
		pending = pending[:0]
	}

	for {
		// Reset timer each loop. Cap the fetch wait so flushes happen even
		// when traffic is too sparse to fill a batch.
		fetchCtx, cancelFetch := context.WithTimeout(ctx, cfg.ClickFlushInterval)
		msg, err := consumer.FetchMessage(fetchCtx)
		cancelFetch()

		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				if len(pending) > 0 {
					flush()
				}
				if ctx.Err() != nil {
					return
				}
				continue
			}
			if ctx.Err() != nil {
				flush()
				return
			}
			log.Printf("fetch error: %v", err)
			time.Sleep(time.Second)
			continue
		}

		var ev kafka.ClickEvent
		if err := json.Unmarshal(msg.Value, &ev); err != nil {
			log.Printf("bad click event, skipping: %v", err)
			pending = append(pending, msg) // commit so we don't replay forever
			continue
		}
		counts[ev.ShortCode]++
		pending = append(pending, msg)

		if len(pending) >= cfg.ClickFlushSize {
			flush()
		}
	}
}
