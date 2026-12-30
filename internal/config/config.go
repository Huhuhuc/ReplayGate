package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

type APIKey struct {
	Tenant string
	Token  string
}

type Config struct {
	MySQLDSN             string
	RedisAddr            string
	RedisPassword        string
	ListenAddr           string
	WorkerMetricsAddr    string
	ArtifactDir          string
	ReplayBin            string
	APIKeys              []APIKey
	LeaseDuration        time.Duration
	HeartbeatInterval    time.Duration
	WorkerPollInterval   time.Duration
	WorkerConcurrency    int
	MaxAttempts          int
	RetryBase            time.Duration
	RetryMax             time.Duration
	TaskTimeout          time.Duration
	RateLimitRPS         float64
	RateLimitBurst       int
	MaxInflightPerTenant int
	MaxArtifactBytes     int64
}

func getenv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func durationEnv(key string, def time.Duration) (time.Duration, error) {
	raw := os.Getenv(key)
	if raw == "" {
		return def, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("%s must be a positive Go duration (got %q)", key, raw)
	}
	return d, nil
}

func Load() (Config, error) {
	cfg := Config{
		MySQLDSN:          getenv("MYSQL_DSN", "replaygate:replaygate@tcp(127.0.0.1:3307)/replaygate?parseTime=true&loc=UTC&charset=utf8mb4"),
		RedisAddr:         getenv("REDIS_ADDR", "127.0.0.1:6380"),
		RedisPassword:     os.Getenv("REDIS_PASSWORD"),
		ListenAddr:        getenv("LISTEN_ADDR", ":8080"),
		WorkerMetricsAddr: os.Getenv("WORKER_METRICS_ADDR"),
		ArtifactDir:       getenv("ARTIFACT_DIR", "./data/artifacts"),
		ReplayBin:         getenv("REPLAY_BIN", "replay"),
	}
	var err error
	if cfg.LeaseDuration, err = durationEnv("LEASE_DURATION", 20*time.Second); err != nil {
		return cfg, err
	}
	if cfg.HeartbeatInterval, err = durationEnv("HEARTBEAT_INTERVAL", 5*time.Second); err != nil {
		return cfg, err
	}
	if cfg.WorkerPollInterval, err = durationEnv("WORKER_POLL_INTERVAL", 200*time.Millisecond); err != nil {
		return cfg, err
	}
	if cfg.RetryBase, err = durationEnv("RETRY_BASE", 2*time.Second); err != nil {
		return cfg, err
	}
	if cfg.RetryMax, err = durationEnv("RETRY_MAX", 60*time.Second); err != nil {
		return cfg, err
	}
	if cfg.TaskTimeout, err = durationEnv("TASK_TIMEOUT", 30*time.Second); err != nil {
		return cfg, err
	}
	if cfg.HeartbeatInterval >= cfg.LeaseDuration {
		return cfg, fmt.Errorf("HEARTBEAT_INTERVAL must be shorter than LEASE_DURATION")
	}

	for name, dest := range map[string]*int{
		"WORKER_CONCURRENCY": &cfg.WorkerConcurrency,
		"MAX_ATTEMPTS":       &cfg.MaxAttempts,
		"RATE_LIMIT_BURST":   &cfg.RateLimitBurst,
	} {
		def := map[string]int{"WORKER_CONCURRENCY": 4, "MAX_ATTEMPTS": 3, "RATE_LIMIT_BURST": 20}[name]
		v, convErr := strconv.Atoi(getenv(name, strconv.Itoa(def)))
		if convErr != nil || v < 1 {
			return cfg, fmt.Errorf("%s must be a positive integer", name)
		}
		*dest = v
	}
	if cfg.MaxInflightPerTenant, err = strconv.Atoi(getenv("MAX_INFLIGHT_PER_TENANT", "200")); err != nil || cfg.MaxInflightPerTenant < 1 {
		return cfg, fmt.Errorf("MAX_INFLIGHT_PER_TENANT must be a positive integer")
	}
	if raw := os.Getenv("RATE_LIMIT_RPS"); raw != "" {
		cfg.RateLimitRPS, err = strconv.ParseFloat(raw, 64)
		if err != nil || cfg.RateLimitRPS <= 0 {
			return cfg, fmt.Errorf("RATE_LIMIT_RPS must be a positive number")
		}
	} else {
		cfg.RateLimitRPS = 5
	}
	if cfg.MaxArtifactBytes, err = strconv.ParseInt(getenv("MAX_ARTIFACT_BYTES", strconv.FormatInt(1<<20, 10)), 10, 64); err != nil || cfg.MaxArtifactBytes < 1 {
		return cfg, fmt.Errorf("MAX_ARTIFACT_BYTES must be a positive integer")
	}

	rawKeys := getenv("API_KEYS", "tenant-a:dev-key-a,tenant-b:dev-key-b")
	for _, item := range strings.Split(rawKeys, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		parts := strings.SplitN(item, ":", 2)
		if len(parts) != 2 || strings.TrimSpace(parts[0]) == "" || strings.TrimSpace(parts[1]) == "" {
			return cfg, fmt.Errorf("API_KEYS entries must be tenant:token")
		}
		cfg.APIKeys = append(cfg.APIKeys, APIKey{Tenant: strings.TrimSpace(parts[0]), Token: strings.TrimSpace(parts[1])})
	}
	if len(cfg.APIKeys) == 0 {
		return cfg, fmt.Errorf("at least one API key is required")
	}
	return cfg, nil
}
