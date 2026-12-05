package config

import (
	"testing"
	"time"
)

// The example file is meant to be copied to .env as-is, so it must load cleanly.
func TestExampleEnvLoads(t *testing.T) {
	cfg, err := Load("../../.example.env")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Port != 8080 || cfg.Host != "127.0.0.1" || cfg.DataDir != "./data" ||
		cfg.Workers != 4 || cfg.JobTimeout != time.Hour || cfg.LogRetention != 50 {
		t.Fatalf("unexpected config: %+v", cfg)
	}
}
