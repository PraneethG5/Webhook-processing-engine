package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/polyglot/webhook-gateway/internal/config"
	"github.com/polyglot/webhook-gateway/internal/db"
	"github.com/polyglot/webhook-gateway/internal/handlers"
	"github.com/polyglot/webhook-gateway/internal/queue"
	"github.com/polyglot/webhook-gateway/internal/ratelimit"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
)

func initRedisWithRetry(rdb *redis.Client, attempts int, delay time.Duration) (*ratelimit.TokenBucketLimiter, error) {
	var lastErr error
	for i := 0; i < attempts; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		err := rdb.Ping(ctx).Err()
		if err == nil {
			limiter, limErr := ratelimit.NewTokenBucketLimiter(ctx, rdb)
			cancel()
			if limErr == nil {
				return limiter, nil
			}
			lastErr = limErr
		} else {
			cancel()
			lastErr = err
		}
		log.Printf("redis init attempt %d/%d failed: %v", i+1, attempts, lastErr)
		time.Sleep(delay)
	}
	return nil, lastErr
}

func runOutboxSweeper(ctx context.Context, store *db.TenantStore, producer *queue.Producer) {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			sweepCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			stale, err := store.FetchStalePendingEvents(sweepCtx, 15*time.Second, 50)
			if err != nil {
				cancel()
				log.Printf("outbox sweeper query error: %v", err)
				continue
			}
			for _, ev := range stale {
				claimed, claimErr := producer.TryClaimOutbox(sweepCtx, ev.EventID)
				if claimErr != nil || !claimed {
					continue
				}
				if _, pushErr := producer.PushEvent(sweepCtx, ev); pushErr != nil {
					_ = producer.ReleaseOutboxClaim(sweepCtx, ev.EventID)
					log.Printf("outbox sweeper push failed for %s: %v", ev.EventID, pushErr)
				} else {
					log.Printf("outbox sweeper recovered pending event %s", ev.EventID)
				}
			}
			cancel()
		}
	}
}

func main() {
	cfg := config.LoadConfig()

	rdb := redis.NewClient(&redis.Options{
		Addr:     cfg.RedisAddr,
		Password: cfg.RedisPassword,
		DB:       0,
	})

	rateLimiter, err := initRedisWithRetry(rdb, 10, 2*time.Second)
	if err != nil {
		log.Fatalf("failed to init redis rate limiter: %v", err)
	}

	tenantStore, err := db.NewTenantStore(cfg.DatabaseURL)
	if err != nil {
		log.Fatalf("failed to init tenant store: %v", err)
	}
	defer tenantStore.Close()

	producer := queue.NewProducer(rdb)
	webhookHandler := handlers.NewWebhookHandler(tenantStore, rateLimiter, producer)

	sweeperCtx, sweeperCancel := context.WithCancel(context.Background())
	go runOutboxSweeper(sweeperCtx, tenantStore, producer)

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/webhooks", webhookHandler.HandleIngest)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	mux.Handle("/metrics", promhttp.Handler())

	server := &http.Server{
		Addr:         ":" + cfg.Port,
		Handler:      mux,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 10 * time.Second,
		IdleTimeout:  120 * time.Second,
	}

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)

	go func() {
		log.Printf("gateway listening on :%s", cfg.Port)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("server error: %v", err)
		}
	}()

	<-stop
	log.Println("shutting down gateway...")
	sweeperCancel()

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()

	if err := server.Shutdown(shutdownCtx); err != nil {
		log.Fatalf("shutdown error: %v", err)
	}

	_ = rdb.Close()
}
