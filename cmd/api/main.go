package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/arun/url-shortner/internal/api"
	"github.com/arun/url-shortner/internal/cache"
	"github.com/arun/url-shortner/internal/config"
	"github.com/arun/url-shortner/internal/db"
	"github.com/arun/url-shortner/internal/kafka"
	"github.com/arun/url-shortner/internal/keys"
	"github.com/arun/url-shortner/internal/store"
)

func main() {
	cfg := config.Load()
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	pool, err := db.Connect(ctx, cfg.PostgresDSN)
	if err != nil {
		log.Fatalf("db connect: %v", err)
	}
	defer pool.Close()

	rcache := cache.New(cfg.RedisAddr, cfg.CacheTTL)
	defer rcache.Close()

	keyPool := keys.NewPool(pool, cfg.PoolBatchSize)
	urlStore := store.NewURLs(pool)

	producer := kafka.NewProducer(cfg.KafkaBrokers, cfg.KafkaClickTopic)
	defer producer.Close()

	srv := api.NewServer(cfg.BaseURL, urlStore, rcache, keyPool, producer)
	httpSrv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           srv.Routes(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		log.Printf("api listening on %s", cfg.HTTPAddr)
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("listen: %v", err)
		}
	}()

	<-ctx.Done()
	log.Println("shutting down api")

	shutdownCtx, c := context.WithTimeout(context.Background(), 10*time.Second)
	defer c()
	if err := httpSrv.Shutdown(shutdownCtx); err != nil {
		log.Printf("shutdown: %v", err)
		os.Exit(1)
	}
}
