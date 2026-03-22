package config

import (
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"time"
)

const (
	defaultListenAddr   = "127.0.0.1:8080"
	defaultLogDir       = "logs"
	defaultTimezone     = "Local"
	defaultTimeout      = 120 * time.Second
	defaultLogQueueSize = 1024
	defaultMaxCapture   = 4 << 20
)

type Config struct {
	UpstreamBaseURL string
	ListenAddr      string
	LogDir          string
	LogTimezone     string
	RequestTimeout  time.Duration
	LogQueueSize    int
	MaxCaptureBytes int
}

func Load() (Config, error) {
	return LoadFromArgs(os.Args[1:])
}

func LoadFromArgs(args []string) (Config, error) {
	cfg := Config{
		UpstreamBaseURL: os.Getenv("UPSTREAM_BASE_URL"),
		ListenAddr:      getenvOrDefault("LISTEN_ADDR", defaultListenAddr),
		LogDir:          getenvOrDefault("LOG_DIR", defaultLogDir),
		LogTimezone:     getenvOrDefault("LOG_TIMEZONE", defaultTimezone),
		RequestTimeout:  defaultTimeout,
		LogQueueSize:    defaultLogQueueSize,
		MaxCaptureBytes: defaultMaxCapture,
	}

	fs := flag.NewFlagSet("ai-message-cache", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.StringVar(&cfg.ListenAddr, "listen", cfg.ListenAddr, "server listen address")

	if err := fs.Parse(args); err != nil {
		return Config{}, fmt.Errorf("parse args: %w", err)
	}

	remainingArgs := fs.Args()
	switch len(remainingArgs) {
	case 0:
	case 1:
		cfg.UpstreamBaseURL = remainingArgs[0]
	default:
		return Config{}, fmt.Errorf("unexpected positional arguments: %v", remainingArgs[1:])
	}

	if cfg.UpstreamBaseURL == "" {
		return Config{}, fmt.Errorf("UPSTREAM_BASE_URL is required")
	}
	if _, err := url.Parse(cfg.UpstreamBaseURL); err != nil {
		return Config{}, fmt.Errorf("parse UPSTREAM_BASE_URL: %w", err)
	}

	if value := os.Getenv("REQUEST_TIMEOUT"); value != "" {
		timeout, err := time.ParseDuration(value)
		if err != nil {
			return Config{}, fmt.Errorf("parse REQUEST_TIMEOUT: %w", err)
		}
		cfg.RequestTimeout = timeout
	}

	if value := os.Getenv("LOG_QUEUE_SIZE"); value != "" {
		size, err := strconv.Atoi(value)
		if err != nil {
			return Config{}, fmt.Errorf("parse LOG_QUEUE_SIZE: %w", err)
		}
		cfg.LogQueueSize = size
	}

	if value := os.Getenv("MAX_CAPTURE_BYTES"); value != "" {
		size, err := strconv.Atoi(value)
		if err != nil {
			return Config{}, fmt.Errorf("parse MAX_CAPTURE_BYTES: %w", err)
		}
		cfg.MaxCaptureBytes = size
	}

	if cfg.LogQueueSize <= 0 {
		return Config{}, fmt.Errorf("LOG_QUEUE_SIZE must be > 0")
	}
	if cfg.MaxCaptureBytes <= 0 {
		return Config{}, fmt.Errorf("MAX_CAPTURE_BYTES must be > 0")
	}

	cfg.LogDir = filepath.Clean(cfg.LogDir)
	return cfg, nil
}

func getenvOrDefault(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}
