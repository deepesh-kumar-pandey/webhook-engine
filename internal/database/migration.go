package database

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"sort"
	"strconv"
	"strings"

	"github.com/deepesh-kumar-pandey/webhook-engine/migrations"
)

func createMigrationTable(ctx context.Context, db *sql.DB) error {
	_, err := db.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS schema_migrations (
			version INTEGER PRIMARY KEY,
			applied_at INTEGER NOT NULL
		)
	`)
	if err != nil {
		return fmt.Errorf("failed to create migration table: %w", err)
	}

	return nil
}

func getMigrationFiles(migrationFS fs.FS) ([]string, error) {
	entries, err := fs.ReadDir(migrationFS, ".")
	if err != nil {
		return nil, fmt.Errorf("failed to read migration files: %w", err)
	}

	var files []string

	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}

		name := entry.Name()

		if !strings.HasSuffix(name, ".up.sql") {
			continue
		}

		files = append(files, name)
	}

	sort.Strings(files)

	return files, nil
}

func getMigrationVersion(filename string) (int, error) {
	parts := strings.SplitN(filename, "_", 2)
	if len(parts) != 2 {
		return 0, fmt.Errorf("invalid migration filename: %s", filename)
	}

	version, err := strconv.Atoi(parts[0])
	if err != nil {
		return 0, fmt.Errorf("invalid migration version: %w", err)
	}

	if version <= 0 {
		return 0, fmt.Errorf("migration version must be positive: %d", version)
	}

	return version, nil
}

func isMigrationApplied(
	ctx context.Context,
	tx *sql.Tx,
	version int,
) (bool, error) {
	var exists bool

	err := tx.QueryRowContext(
		ctx,
		`SELECT EXISTS(
			SELECT 1 FROM schema_migrations WHERE version = ?
		)`,
		version,
	).Scan(&exists)

	if err != nil {
		return false, fmt.Errorf("failed to check migration version: %w", err)
	}

	return exists, nil
}

func rollbackTransaction(tx *sql.Tx) error {
	if err := tx.Rollback(); err != nil && !errors.Is(err, sql.ErrTxDone) {
		return fmt.Errorf("failed to rollback migration transaction: %w", err)
	}

	return nil
}

func RunMigrations(ctx context.Context, db *sql.DB) error {
	return runMigrations(ctx, db, migrations.Files)
}

func runMigrations(ctx context.Context, db *sql.DB, migrationFS fs.FS) error {
	if ctx == nil {
		return fmt.Errorf("context cannot be nil")
	}

	if db == nil {
		return fmt.Errorf("database connection cannot be nil")
	}

	if err := createMigrationTable(ctx, db); err != nil {
		return err
	}

	files, err := getMigrationFiles(migrationFS)
	if err != nil {
		return err
	}

	for _, filename := range files {
		version, err := getMigrationVersion(filename)
		if err != nil {
			return err
		}

		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return fmt.Errorf("failed to begin migration transaction: %w", err)
		}

		applied, err := isMigrationApplied(ctx, tx, version)
		if err != nil {
			return errors.Join(err, rollbackTransaction(tx))
		}

		if applied {
			if err := rollbackTransaction(tx); err != nil {
				return err
			}
			continue
		}

		migrationSQL, err := fs.ReadFile(migrationFS, filename)
		if err != nil {
			return errors.Join(
				fmt.Errorf("failed to read migration %s: %w", filename, err),
				rollbackTransaction(tx),
			)
		}

		if _, err := tx.ExecContext(ctx, string(migrationSQL)); err != nil {
			return errors.Join(
				fmt.Errorf("failed to execute migration %s: %w", filename, err),
				rollbackTransaction(tx),
			)
		}

		_, err = tx.ExecContext(
			ctx,
			`INSERT INTO schema_migrations (version, applied_at)
			VALUES (?, CAST(strftime('%s', 'now') AS INTEGER))`,
			version,
		)
		if err != nil {
			return errors.Join(
				fmt.Errorf("failed to record migration %s: %w", filename, err),
				rollbackTransaction(tx),
			)
		}

		if err := tx.Commit(); err != nil {
			return fmt.Errorf("failed to commit migration %s: %w", filename, err)
		}
	}

	return nil
}
