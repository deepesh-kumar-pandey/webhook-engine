package main

import (
	"time"

	databasepkg "github.com/deepesh-kumar-pandey/webhook-engine/internal/database"
)

type Config struct {
	DatabaseConfig  databasepkg.Config
	ServerAddress   string
	MaxAttempts     int
	ShutdownTimeout time.Duration
}

func defaultConfig() Config {
	return Config{
		DatabaseConfig: databasepkg.Config{
			Path:                "webhook.db",
			MaxReadConnections:  4,
			MaxWriteConnections: 1,
			BusyTimeout:         5 * time.Second,
		},
		ServerAddress:   ":8080",
		MaxAttempts:     5,
		ShutdownTimeout: 10 * time.Second,
	}
}
