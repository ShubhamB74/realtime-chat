// Command worker runs the asynchronous half of the platform: the transactional-outbox publisher
// (PostgreSQL -> Kafka) and the event consumers (Kafka -> derived work). It is deliberately
// separate from the API: if the worker or Kafka is down, messaging keeps working and the backlog
// simply waits in the outbox table (ADR-012).
//
// Roles are chosen with WORKER_ROLES (default "outbox,planner"). Several workers can run at the
// same time: one outbox publisher is elected through a PostgreSQL advisory lock, and consumers
// share their group's partitions.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"realtime-chat/backend/internal/app/outbox"
	"realtime-chat/backend/internal/app/planner"
	"realtime-chat/backend/internal/platform/config"
	"realtime-chat/backend/internal/platform/events"
	"realtime-chat/backend/internal/platform/health"
	"realtime-chat/backend/internal/platform/httpx"
	"realtime-chat/backend/internal/platform/kafka"
	"realtime-chat/backend/internal/platform/logging"
	"realtime-chat/backend/internal/platform/retry"
	"realtime-chat/backend/internal/store/postgres"
	redisstore "realtime-chat/backend/internal/store/redis"
)

const (
	mainTopicRetentionMS = int64(7 * 24 * time.Hour / time.Millisecond)
	dlqTopicRetentionMS  = int64(30 * 24 * time.Hour / time.Millisecond)
	dlqPartitions        = 3
)

func main() { os.Exit(run()) }

func run() int {
	healthcheck := flag.Bool("healthcheck", false, "probe /healthz on the local listener and exit (container health check)")
	initTopics := flag.Bool("init-topics", false, "create the Kafka topics and exit (needs only KAFKA_BROKERS)")
	flag.Parse()

	if *healthcheck {
		return probe(envOr("WORKER_HTTP_ADDR", ":8090"))
	}
	if *initTopics {
		return runInitTopics()
	}

	cfg, err := config.LoadWorker(os.Getenv)
	if err != nil {
		fmt.Fprintf(os.Stderr, "configuration error:\n%v\n", err)
		return 2
	}
	logger, err := logging.New(os.Stdout, cfg.LogLevel, cfg.LogFormat)
	if err != nil {
		fmt.Fprintf(os.Stderr, "configuration error: %v\n", err)
		return 2
	}
	slog.SetDefault(logger)
	logger.Info("starting worker", slog.Any("config", cfg))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := postgres.Connect(ctx, cfg.DatabaseURL, 0, logger)
	if err != nil {
		logger.Error("postgres unavailable", slog.String("error", err.Error()))
		return 1
	}
	defer pool.Close()
	store := postgres.NewStore(pool)

	if cfg.EnsureTopics {
		if err := retry.Do(ctx, retry.DefaultPolicy(), func(ctx context.Context) error { return ensureTopics(ctx, cfg) },
			func(attempt int, err error, wait time.Duration) {
				logger.Warn("kafka not ready for topic creation, retrying", slog.Int("attempt", attempt), slog.String("error", err.Error()))
			}); err != nil {
			logger.Error("could not ensure Kafka topics", slog.String("error", err.Error()))
			return 1
		}
	}

	workerID := cfg.WorkerID
	if workerID == "" {
		host, _ := os.Hostname()
		workerID = fmt.Sprintf("worker-%s-%d", host, os.Getpid())
	}
	producer, err := kafka.NewProducer(cfg.KafkaBrokers, workerID)
	if err != nil {
		logger.Error("kafka producer failed", slog.String("error", err.Error()))
		return 1
	}
	defer producer.Close()

	checks := []health.Check{
		{Name: "postgres", Required: true, Fn: pool.Ping},
		{Name: "kafka", Required: true, Fn: health.AnyTCPCheck(cfg.KafkaBrokers)},
	}

	var wg sync.WaitGroup
	if cfg.HasRole(config.RoleOutbox) {
		pub := &outbox.Publisher{
			Store: store, Producer: producer, Leader: postgres.NewLeader(pool, postgres.OutboxLeaderKey),
			Name: workerID, Poll: cfg.OutboxPollInterval, BatchSize: cfg.OutboxBatchSize, Retention: cfg.OutboxRetention, Log: logger,
		}
		wg.Add(2)
		go func() { defer wg.Done(); _ = pub.Run(ctx) }()
		go func() { defer wg.Done(); pruneConsumedLoop(ctx, store, cfg.ConsumedRetention, logger) }()
	}
	if cfg.HasRole(config.RolePlanner) {
		rdb, err := redisstore.Connect(ctx, cfg.RedisURL, logger)
		if err != nil {
			logger.Error("redis unavailable", slog.String("error", err.Error()))
			return 1
		}
		defer func() { _ = rdb.Close() }()
		checks = append(checks, health.Check{Name: "redis", Required: false, Fn: func(ctx context.Context) error { return rdb.Ping(ctx).Err() }})

		pl := &planner.Planner{Store: store, Presence: redisstore.NewPresence(rdb, "presence:"), Log: logger}
		consumer, err := kafka.NewConsumer(cfg.KafkaBrokers, cfg.GroupPrefix+".planner", []string{events.TopicMessageCreated}, workerID)
		if err != nil {
			logger.Error("kafka consumer failed", slog.String("error", err.Error()))
			return 1
		}
		defer consumer.Close()
		runner := &events.Runner{
			Name: "planner", Fetcher: consumer, Store: store, DLQ: producer,
			Handlers:    map[string]events.Handler{events.TypeMessageCreated: pl.Handle},
			MaxAttempts: cfg.ConsumerMaxAttempt, Log: logger,
		}
		wg.Add(2)
		go func() { defer wg.Done(); _ = runner.Run(ctx) }()
		go func() { defer wg.Done(); logRunnerStats(ctx, runner, logger) }()
	}

	readiness := health.New(checks, 2*time.Second, logger)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", health.Liveness)
	mux.HandleFunc("GET /readyz", readiness.Readiness)
	mux.HandleFunc("/", httpx.NotFound)
	srv := httpx.NewServer(cfg.HTTPAddr, httpx.Chain(mux, httpx.RequestID, httpx.AccessLog(logger), httpx.Recover(logger), httpx.SecurityHeaders),
		httpx.Timeouts{ReadHeader: 5 * time.Second, Read: 10 * time.Second, Write: 10 * time.Second, Idle: 30 * time.Second}, logger)
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("health server failed", slog.String("error", err.Error()))
		}
	}()

	<-ctx.Done()
	logger.Info("shutdown signal received; finishing in-flight work")
	readiness.SetDraining()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)

	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
		logger.Info("worker stopped cleanly")
		return 0
	case <-shutdownCtx.Done():
		logger.Warn("worker did not stop in time; unfinished work will be redelivered and deduplicated")
		return 1
	}
}

func ensureTopics(ctx context.Context, cfg config.WorkerConfig) error {
	mainTopics, dlqTopics := kafka.Topics()
	return kafka.EnsureTopics(ctx, cfg.KafkaBrokers,
		kafka.TopicSet{Topics: mainTopics, Partitions: cfg.TopicPartitions, ReplicationFactor: cfg.ReplicationFactor, RetentionMS: mainTopicRetentionMS},
		kafka.TopicSet{Topics: dlqTopics, Partitions: dlqPartitions, ReplicationFactor: cfg.ReplicationFactor, RetentionMS: dlqTopicRetentionMS},
	)
}

// runInitTopics creates the topics and exits. It needs only the Kafka settings, so the database
// and Redis URLs are stubbed for the shared validator.
func runInitTopics() int {
	getenv := func(k string) string {
		switch {
		case k == "DATABASE_URL" && os.Getenv(k) == "":
			return "postgres://unused"
		case k == "WORKER_ROLES":
			return config.RoleOutbox
		}
		return os.Getenv(k)
	}
	cfg, err := config.LoadWorker(getenv)
	if err != nil {
		fmt.Fprintf(os.Stderr, "configuration error:\n%v\n", err)
		return 2
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := ensureTopics(ctx, cfg); err != nil {
		fmt.Fprintln(os.Stderr, "could not create topics:", err)
		return 1
	}
	fmt.Println("topics ready")
	return 0
}

func pruneConsumedLoop(ctx context.Context, store *postgres.Store, retention time.Duration, logger *slog.Logger) {
	t := time.NewTicker(time.Hour)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			for {
				n, err := store.PruneConsumed(ctx, time.Now().Add(-retention), 5000)
				if err != nil {
					logger.Warn("prune consumed events failed", slog.String("error", err.Error()))
					break
				}
				if n < 5000 {
					break
				}
			}
		}
	}
}

func logRunnerStats(ctx context.Context, r *events.Runner, logger *slog.Logger) {
	t := time.NewTicker(30 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			logger.Info("consumer stats", slog.String("consumer", r.Name),
				slog.Int64("processed", r.Processed.Load()), slog.Int64("duplicates", r.Duplicates.Load()),
				slog.Int64("retried", r.Retried.Load()), slog.Int64("dead_lettered", r.DeadLettered.Load()),
				slog.Int64("ignored", r.Ignored.Load()))
		}
	}
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func probe(addr string) int {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, httpx.LocalURL(addr, "/healthz"), nil)
	if err != nil {
		return 1
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 1
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return 1
	}
	return 0
}
