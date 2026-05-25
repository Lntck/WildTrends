package config

import (
	"os"
	"strconv"
	"time"
)

type Config struct {
	HTTPPort       string
	NATSURL        string
	NATSStream     string
	NATSSubject    string
	NATSDurable    string
	WindowSec      int64
	TopCacheSize   int
	SpamWindowSec  int64
	SpamMaxHits    int
	MaxFutureSkew  int64
	PullBatch      int
	PullWait       time.Duration
	StreamMaxAge   time.Duration
	MaxQueryLength int
	TopMaxLimit    int
}

func Load() Config {
	cfg := Config{
		HTTPPort:       getEnv("HTTP_PORT", "8080"),
		NATSURL:        getEnv("NATS_URL", "nats://nats:4222"),
		NATSStream:     getEnv("NATS_STREAM", "WT"),
		NATSSubject:    getEnv("NATS_SUBJECT", "search.events"),
		NATSDurable:    getEnv("NATS_DURABLE", "search_consumer"),
		WindowSec:      getEnvInt64("WINDOW_SEC", 300),
		TopCacheSize:   getEnvInt("TOP_CACHE_SIZE", 50),
		SpamWindowSec:  getEnvInt64("SPAM_WINDOW_SEC", 30),
		SpamMaxHits:    getEnvInt("SPAM_MAX_HITS", 3),
		MaxFutureSkew:  getEnvInt64("MAX_FUTURE_SKEW_SEC", 30),
		PullBatch:      getEnvInt("PULL_BATCH", 200),
		PullWait:       time.Duration(getEnvInt("PULL_WAIT_MS", 2000)) * time.Millisecond,
		StreamMaxAge:   time.Duration(getEnvInt64("NATS_STREAM_MAX_AGE_SEC", 600)) * time.Second,
		MaxQueryLength: getEnvInt("MAX_QUERY_LENGTH", 256),
		TopMaxLimit:    getEnvInt("TOP_MAX_LIMIT", 100),
	}
	if cfg.WindowSec <= 0 {
		cfg.WindowSec = 300
	}
	if cfg.TopCacheSize < 0 {
		cfg.TopCacheSize = 0
	}
	if cfg.PullBatch <= 0 {
		cfg.PullBatch = 200
	}
	if cfg.TopMaxLimit <= 0 {
		cfg.TopMaxLimit = 100
	}
	return cfg
}

func getEnv(key, fallback string) string {
	val := os.Getenv(key)
	if val == "" {
		return fallback
	}
	return val
}

func getEnvInt(key string, fallback int) int {
	val := os.Getenv(key)
	if val == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(val)
	if err != nil {
		return fallback
	}
	return parsed
}

func getEnvInt64(key string, fallback int64) int64 {
	val := os.Getenv(key)
	if val == "" {
		return fallback
	}
	parsed, err := strconv.ParseInt(val, 10, 64)
	if err != nil {
		return fallback
	}
	return parsed
}
