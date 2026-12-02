package delivery

import (
	"context"
	"testing"
)

func TestSQLiteRuntimeVersion(t *testing.T) {
	environment := newBenchmarkEnvironment(t)

	var version string
	err := environment.db.WriteDB.QueryRowContext(
		context.Background(),
		"SELECT sqlite_version()",
	).Scan(&version)
	if err != nil {
		t.Fatalf("failed to get SQLite version: %v", err)
	}

	t.Logf("Go SQLite runtime version: %s", version)
}

func TestSQLiteRuntimeSettings(t *testing.T) {
	environment := newBenchmarkEnvironment(t)
	ctx := context.Background()

	queries := []string{
		"PRAGMA page_size",
		"PRAGMA cache_size",
		"PRAGMA mmap_size",
		"PRAGMA temp_store",
		"PRAGMA journal_mode",
		"PRAGMA synchronous",
	}

	for _, query := range queries {
		var value any

		err := environment.db.WriteDB.QueryRowContext(
			ctx,
			query,
		).Scan(&value)
		if err != nil {
			t.Fatalf("failed to execute %s: %v", query, err)
		}

		t.Logf("%s = %v", query, value)
	}
}
