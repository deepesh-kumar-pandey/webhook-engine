package monitor

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

var (
	resolveDatabasePath = filepath.Abs

	openDatabase = sql.Open

	closeDatabase = func(db *sql.DB) error {
		return db.Close()
	}
)

type Config struct {
	DatabasePath string
	BusyTimeout  time.Duration
}

type Monitor struct {
	db *sql.DB
}

func New(ctx context.Context, cfg Config) (*Monitor, error) {
	if ctx == nil {
		return nil, errors.New("context cannot be nil")
	}

	if strings.TrimSpace(cfg.DatabasePath) == "" {
		return nil, errors.New("database path cannot be empty")
	}

	if cfg.BusyTimeout <= 0 {
		return nil, errors.New("busy timeout must be greater than zero")
	}

	databasePath, err := resolveDatabasePath(cfg.DatabasePath)
	if err != nil {
		return nil, fmt.Errorf("failed to resolve database path: %w", err)
	}

	query := url.Values{}
	query.Set("mode", "ro")
	query.Add("_pragma", fmt.Sprintf(
		"busy_timeout(%d)",
		max(cfg.BusyTimeout.Milliseconds(), 1),
	))
	query.Add("_pragma", "foreign_keys(ON)")

	dsn := (&url.URL{
		Scheme:   "file",
		Path:     databasePath,
		RawQuery: query.Encode(),
	}).String()

	db, err := openDatabase("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("failed to open monitoring database: %w", err)
	}

	db.SetMaxOpenConns(2)
	db.SetMaxIdleConns(2)
	db.SetConnMaxLifetime(0)

	if err := db.PingContext(ctx); err != nil {
		if closeErr := closeDatabase(db); closeErr != nil {
			return nil, errors.Join(
				fmt.Errorf("failed to ping monitoring database: %w", err),
				fmt.Errorf("failed to close monitoring database: %w", closeErr),
			)
		}

		return nil, fmt.Errorf("failed to ping monitoring database: %w", err)
	}

	return &Monitor{db: db}, nil
}

func (m *Monitor) Close() error {
	if m == nil || m.db == nil {
		return nil
	}

	if err := closeDatabase(m.db); err != nil {
		return fmt.Errorf("failed to close monitoring database: %w", err)
	}

	return nil
}
