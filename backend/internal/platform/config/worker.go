package config

import (
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// WorkerConfig configures cmd/worker (the outbox publisher and the event consumers). It is
// loaded separately from Config so the API's configuration stays unchanged.
type WorkerConfig struct {
	Env       string
	LogLevel  string
	LogFormat string
	HTTPAddr  string // health endpoints

	DatabaseURL  string
	RedisURL     string
	KafkaBrokers []string

	Roles    []string // "outbox", "planner"
	WorkerID string   // recorded as the producer on published events

	TopicPartitions   int32
	ReplicationFactor int16
	EnsureTopics      bool

	OutboxPollInterval time.Duration
	OutboxBatchSize    int
	OutboxRetention    time.Duration
	ConsumedRetention  time.Duration
	ConsumerMaxAttempt int
	GroupPrefix        string

	ShutdownTimeout time.Duration
}

// Worker roles.
const (
	RoleOutbox  = "outbox"
	RolePlanner = "planner"
)

// HasRole reports whether the worker was asked to run a role.
func (c WorkerConfig) HasRole(r string) bool {
	for _, x := range c.Roles {
		if x == r {
			return true
		}
	}
	return false
}

// LoadWorker reads and validates the worker configuration. Error text never contains URLs.
func LoadWorker(getenv func(string) string) (WorkerConfig, error) {
	var errs []error
	str := func(key, def string) string {
		if v := strings.TrimSpace(getenv(key)); v != "" {
			return v
		}
		return def
	}
	num := func(key string, def, lo, hi int64) int64 {
		raw := strings.TrimSpace(getenv(key))
		if raw == "" {
			return def
		}
		n, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || n < lo || n > hi {
			errs = append(errs, fmt.Errorf("%s: must be an integer between %d and %d", key, lo, hi))
			return def
		}
		return n
	}
	dur := func(key string, def time.Duration) time.Duration {
		raw := strings.TrimSpace(getenv(key))
		if raw == "" {
			return def
		}
		d, err := time.ParseDuration(raw)
		if err != nil || d <= 0 {
			errs = append(errs, fmt.Errorf("%s: must be a positive duration (got %q)", key, raw))
			return def
		}
		return d
	}

	env := str("APP_ENV", "development")
	cfg := WorkerConfig{
		Env:                env,
		LogLevel:           str("LOG_LEVEL", "info"),
		LogFormat:          str("LOG_FORMAT", "json"),
		HTTPAddr:           str("WORKER_HTTP_ADDR", ":8090"),
		DatabaseURL:        strings.TrimSpace(getenv("DATABASE_URL")),
		RedisURL:           strings.TrimSpace(getenv("REDIS_URL")),
		WorkerID:           str("WORKER_ID", ""),
		TopicPartitions:    int32(num("KAFKA_TOPIC_PARTITIONS", 12, 1, 1000)), //nolint:gosec // range-checked
		ReplicationFactor:  int16(num("KAFKA_REPLICATION_FACTOR", 1, 1, 10)),  //nolint:gosec // range-checked
		OutboxPollInterval: dur("OUTBOX_POLL_INTERVAL", 200*time.Millisecond),
		OutboxBatchSize:    int(num("OUTBOX_BATCH_SIZE", 100, 1, 5000)),
		OutboxRetention:    dur("OUTBOX_RETENTION", 24*time.Hour),
		ConsumedRetention:  dur("CONSUMED_EVENTS_RETENTION", 7*24*time.Hour),
		ConsumerMaxAttempt: int(num("CONSUMER_MAX_ATTEMPTS", 5, 1, 50)),
		GroupPrefix:        str("CONSUMER_GROUP_PREFIX", "chat"),
		ShutdownTimeout:    dur("SHUTDOWN_TIMEOUT", 20*time.Second),
	}
	switch env {
	case "development", "test", "production":
	default:
		errs = append(errs, fmt.Errorf("APP_ENV: must be development, test or production (got %q)", env))
	}
	switch cfg.LogFormat {
	case "json", "text":
	default:
		errs = append(errs, fmt.Errorf("LOG_FORMAT: must be json or text (got %q)", cfg.LogFormat))
	}

	// Topic creation is convenient in development and dangerous in production (partition counts
	// and replication are an operations decision), so it defaults to off there.
	cfg.EnsureTopics = env != "production"
	if raw := strings.TrimSpace(getenv("ENSURE_TOPICS_ON_START")); raw != "" {
		b, err := strconv.ParseBool(raw)
		if err != nil {
			errs = append(errs, errors.New("ENSURE_TOPICS_ON_START: must be true or false"))
		} else {
			cfg.EnsureTopics = b
		}
	}

	for _, b := range strings.Split(getenv("KAFKA_BROKERS"), ",") {
		if b = strings.TrimSpace(b); b != "" {
			cfg.KafkaBrokers = append(cfg.KafkaBrokers, b)
		}
	}
	if len(cfg.KafkaBrokers) == 0 {
		errs = append(errs, errors.New("KAFKA_BROKERS: required"))
	}

	roles := str("WORKER_ROLES", RoleOutbox+","+RolePlanner)
	seen := map[string]bool{}
	for _, r := range strings.Split(roles, ",") {
		r = strings.TrimSpace(r)
		switch r {
		case RoleOutbox, RolePlanner:
			if !seen[r] {
				seen[r] = true
				cfg.Roles = append(cfg.Roles, r)
			}
		case "":
		default:
			errs = append(errs, fmt.Errorf("WORKER_ROLES: unknown role %q (valid: outbox, planner)", r))
		}
	}
	if len(cfg.Roles) == 0 {
		errs = append(errs, errors.New("WORKER_ROLES: at least one role is required"))
	}

	if cfg.DatabaseURL == "" {
		errs = append(errs, errors.New("DATABASE_URL: required"))
	} else if u, err := url.Parse(cfg.DatabaseURL); err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") {
		errs = append(errs, errors.New("DATABASE_URL: must be a postgres:// or postgresql:// URL"))
	} else if env == "production" && u.Query().Get("sslmode") == "disable" {
		errs = append(errs, errors.New("DATABASE_URL: sslmode=disable is not allowed when APP_ENV=production"))
	}
	if cfg.HasRole(RolePlanner) {
		if cfg.RedisURL == "" {
			errs = append(errs, errors.New("REDIS_URL: required for the planner role (presence lookups)"))
		} else if u, err := url.Parse(cfg.RedisURL); err != nil || (u.Scheme != "redis" && u.Scheme != "rediss") {
			errs = append(errs, errors.New("REDIS_URL: must be a redis:// or rediss:// URL"))
		}
	}

	if len(errs) > 0 {
		return WorkerConfig{}, errors.Join(errs...)
	}
	return cfg, nil
}

// LogValue implements slog.LogValuer and redacts credentials.
func (c WorkerConfig) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("env", c.Env),
		slog.Any("roles", c.Roles),
		slog.Any("kafka_brokers", c.KafkaBrokers),
		slog.String("database", redact(c.DatabaseURL)),
		slog.String("redis", redact(c.RedisURL)),
		slog.Bool("ensure_topics", c.EnsureTopics),
		slog.Duration("outbox_poll_interval", c.OutboxPollInterval),
		slog.Int("consumer_max_attempts", c.ConsumerMaxAttempt),
	)
}
