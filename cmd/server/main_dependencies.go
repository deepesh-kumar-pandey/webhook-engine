package main

import (
	"context"
	"net/http"

	databasepkg "github.com/deepesh-kumar-pandey/webhook-engine/internal/database"
)

var (
	openDatabase = func(
		ctx context.Context,
		cfg databasepkg.Config,
	) (*databasepkg.SQLite, error) {
		return databasepkg.NewSQLite(ctx, cfg)
	}

	runMigrations = databasepkg.RunMigrations

	listenAndServe = func(server *http.Server) error {
		return server.ListenAndServe()
	}
)
