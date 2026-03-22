package config

import (
	"testing"
	"time"
)

func TestLoadFromArgsUsesListenFlagAndUpstreamPositional(t *testing.T) {
	t.Setenv("UPSTREAM_BASE_URL", "https://env.example")
	t.Setenv("LISTEN_ADDR", "127.0.0.1:8080")

	cfg, err := LoadFromArgs([]string{"--listen", ":6789", "https://api.openai.com"})
	if err != nil {
		t.Fatalf("LoadFromArgs returned error: %v", err)
	}

	if cfg.ListenAddr != ":6789" {
		t.Fatalf("ListenAddr = %q, want %q", cfg.ListenAddr, ":6789")
	}
	if cfg.UpstreamBaseURL != "https://api.openai.com" {
		t.Fatalf("UpstreamBaseURL = %q, want %q", cfg.UpstreamBaseURL, "https://api.openai.com")
	}
	if cfg.RequestTimeout != 120*time.Second {
		t.Fatalf("RequestTimeout = %v, want %v", cfg.RequestTimeout, 120*time.Second)
	}
}

func TestLoadFromArgsRejectsExtraPositionalArgs(t *testing.T) {
	t.Setenv("UPSTREAM_BASE_URL", "")

	_, err := LoadFromArgs([]string{"https://api.openai.com", "extra"})
	if err == nil {
		t.Fatal("LoadFromArgs returned nil error, want error")
	}
}
