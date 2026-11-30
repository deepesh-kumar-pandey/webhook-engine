package main

import (
	"testing"
	"time"
)

func TestDefaultConfig(t *testing.T) {
	cfg := defaultConfig()

	if cfg.DatabaseConfig.Path != "webhook.db" {
		t.Errorf("expected database path webhook.db, got %s", cfg.DatabaseConfig.Path)
	}

	if cfg.DatabaseConfig.MaxReadConnections != 4 {
		t.Errorf("expected 4 read connections, got %d", cfg.DatabaseConfig.MaxReadConnections)
	}

	if cfg.DatabaseConfig.MaxWriteConnections != 1 {
		t.Errorf("expected 1 write connection, got %d", cfg.DatabaseConfig.MaxWriteConnections)
	}

	if cfg.DatabaseConfig.BusyTimeout != 5*time.Second {
		t.Errorf("expected busy timeout 5s, got %v", cfg.DatabaseConfig.BusyTimeout)
	}

	if cfg.ServerAddress != ":8080" {
		t.Errorf("expected server address :8080, got %s", cfg.ServerAddress)
	}

	if cfg.MaxAttempts != 5 {
		t.Errorf("expected max attempts 5, got %d", cfg.MaxAttempts)
	}

	if cfg.ShutdownTimeout != 10*time.Second {
		t.Errorf("expected shutdown timeout 10s, got %v", cfg.ShutdownTimeout)
	}
}
