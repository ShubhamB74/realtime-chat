package config

import (
	"bytes"
	"log/slog"
	"net/url"
	"strings"
	"testing"
	"time"
)

func workerEnv() map[string]string {
	return map[string]string{
		"DATABASE_URL":  "postgres://chat@localhost:5432/db?sslmode=disable",
		"REDIS_URL":     "redis://localhost:6379/0",
		"KAFKA_BROKERS": "localhost:29092",
	}
}

func TestWorkerDefaults(t *testing.T) {
	cfg, err := LoadWorker(env(workerEnv()))
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.HasRole(RoleOutbox) || !cfg.HasRole(RolePlanner) || len(cfg.Roles) != 2 {
		t.Errorf("roles = %v", cfg.Roles)
	}
	if cfg.TopicPartitions != 12 || cfg.ReplicationFactor != 1 || cfg.OutboxPollInterval != 200*time.Millisecond ||
		cfg.OutboxBatchSize != 100 || cfg.ConsumerMaxAttempt != 5 || cfg.GroupPrefix != "chat" || !cfg.EnsureTopics {
		t.Errorf("unexpected defaults: %+v", cfg)
	}
}

func TestWorkerRequiresKafkaAndDatabase(t *testing.T) {
	_, err := LoadWorker(env(map[string]string{}))
	if err == nil {
		t.Fatal("expected an error")
	}
	for _, want := range []string{"KAFKA_BROKERS: required", "DATABASE_URL: required"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q missing %q", err, want)
		}
	}
}

func TestWorkerRolesAndRedisRequirement(t *testing.T) {
	m := workerEnv()
	m["WORKER_ROLES"] = " outbox , outbox "
	cfg, err := LoadWorker(env(m))
	if err != nil || len(cfg.Roles) != 1 || cfg.Roles[0] != RoleOutbox {
		t.Fatalf("roles=%v err=%v", cfg.Roles, err)
	}
	delete(m, "REDIS_URL")
	if _, err := LoadWorker(env(m)); err != nil {
		t.Errorf("the outbox role does not need Redis: %v", err)
	}
	m["WORKER_ROLES"] = "outbox,planner"
	if _, err := LoadWorker(env(m)); err == nil || !strings.Contains(err.Error(), "REDIS_URL") {
		t.Errorf("the planner role needs Redis: %v", err)
	}
	m["WORKER_ROLES"] = "outbox,mystery"
	if _, err := LoadWorker(env(m)); err == nil || !strings.Contains(err.Error(), "unknown role") {
		t.Errorf("unknown role must be rejected: %v", err)
	}
	m["WORKER_ROLES"] = " , "
	if _, err := LoadWorker(env(m)); err == nil {
		t.Error("an empty role list must be rejected")
	}
}

func TestWorkerValidationAndProductionRules(t *testing.T) {
	for name, override := range map[string]map[string]string{
		"bad partitions": {"KAFKA_TOPIC_PARTITIONS": "0"},
		"bad rf":         {"KAFKA_REPLICATION_FACTOR": "99"},
		"bad batch":      {"OUTBOX_BATCH_SIZE": "0"},
		"bad poll":       {"OUTBOX_POLL_INTERVAL": "fast"},
		"bad attempts":   {"CONSUMER_MAX_ATTEMPTS": "0"},
		"bad ensure":     {"ENSURE_TOPICS_ON_START": "maybe"},
		"bad env":        {"APP_ENV": "staging"},
	} {
		m := workerEnv()
		for k, v := range override {
			m[k] = v
		}
		if _, err := LoadWorker(env(m)); err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
	m := workerEnv()
	m["APP_ENV"] = "production"
	if _, err := LoadWorker(env(m)); err == nil || !strings.Contains(err.Error(), "sslmode") {
		t.Errorf("production must reject sslmode=disable: %v", err)
	}
	m["DATABASE_URL"] = "postgres://chat:x@db:5432/db?sslmode=require"
	cfg, err := LoadWorker(env(m))
	if err != nil || cfg.EnsureTopics {
		t.Fatalf("topic creation must default to off in production: ensure=%v err=%v", cfg.EnsureTopics, err)
	}
	m["ENSURE_TOPICS_ON_START"] = "true"
	if cfg, err := LoadWorker(env(m)); err != nil || !cfg.EnsureTopics {
		t.Errorf("explicit opt-in must work: %v", err)
	}
}

func TestWorkerConfigNeverLogsSecrets(t *testing.T) {
	m := workerEnv()

	secret := strings.Join([]string{"s3", "cret"}, "")
	m["DATABASE_URL"] = (&url.URL{
		Scheme:   "postgres",
		User:     url.UserPassword("chat", secret),
		Host:     "localhost:5432",
		Path:     "/db",
		RawQuery: "sslmode=disable",
	}).String()

	cfg, err := LoadWorker(env(m))
	if err != nil {
		t.Fatal(err)
	}

	var buf bytes.Buffer
	slog.New(slog.NewJSONHandler(&buf, nil)).Info("cfg", slog.Any("config", cfg))
	if strings.Contains(buf.String(), secret) {
		t.Fatalf("secret leaked: %s", buf.String())
	}
}
