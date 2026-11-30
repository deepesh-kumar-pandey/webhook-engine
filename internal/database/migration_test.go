package database

import (
	"context"
	"database/sql"
	"io/fs"
	"path/filepath"
	"testing"
	"testing/fstest"
	"time"

	_ "modernc.org/sqlite"
)

func setupMigrationTestDB(t *testing.T) *sql.DB {
	t.Helper()

	dbPath := filepath.Join(t.TempDir(), "migration_test.db")

	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("failed to open test database: %v", err)
	}

	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("failed to close test database: %v", err)
		}
	})

	return db
}

func TestRunMigrations(t *testing.T) {
	db := setupMigrationTestDB(t)
	ctx := context.Background()

	err := RunMigrations(ctx, db)
	if err != nil {
		t.Fatalf("expected migrations to run successfully, got: %v", err)
	}

	var tableExists bool

	err = db.QueryRowContext(
		ctx,
		`SELECT EXISTS(
			SELECT 1 FROM sqlite_master
			WHERE type = 'table' AND name = 'jobs'
		)`,
	).Scan(&tableExists)

	if err != nil {
		t.Fatalf("failed to check jobs table: %v", err)
	}

	if !tableExists {
		t.Fatal("expected jobs table to exist")
	}

	var migrationCount int

	err = db.QueryRowContext(
		ctx,
		"SELECT COUNT(*) FROM schema_migrations",
	).Scan(&migrationCount)

	if err != nil {
		t.Fatalf("failed to count applied migrations: %v", err)
	}

	if migrationCount == 0 {
		t.Fatal("expected at least one migration to be recorded")
	}
}

func TestRunMigrationsAlreadyApplied(t *testing.T) {
	db := setupMigrationTestDB(t)
	ctx := context.Background()

	if err := RunMigrations(ctx, db); err != nil {
		t.Fatalf("first migration run failed: %v", err)
	}

	var firstCount int

	err := db.QueryRowContext(
		ctx,
		"SELECT COUNT(*) FROM schema_migrations",
	).Scan(&firstCount)

	if err != nil {
		t.Fatalf("failed to count first migration run: %v", err)
	}

	if err := RunMigrations(ctx, db); err != nil {
		t.Fatalf("second migration run failed: %v", err)
	}

	var secondCount int

	err = db.QueryRowContext(
		ctx,
		"SELECT COUNT(*) FROM schema_migrations",
	).Scan(&secondCount)

	if err != nil {
		t.Fatalf("failed to count second migration run: %v", err)
	}

	if firstCount != secondCount {
		t.Fatalf(
			"expected migration count to remain %d, got %d",
			firstCount,
			secondCount,
		)
	}
}

func TestRunMigrationsNilDatabase(t *testing.T) {
	err := RunMigrations(context.Background(), nil)

	if err == nil {
		t.Fatal("expected error for nil database")
	}
}

func TestRunMigrationsDatabaseError(t *testing.T) {
	db := setupMigrationTestDB(t)

	if err := db.Close(); err != nil {
		t.Fatalf("failed to close test database: %v", err)
	}

	err := RunMigrations(context.Background(), db)

	if err == nil {
		t.Fatal("expected error when database is closed")
	}
}

func TestGetMigrationVersion(t *testing.T) {
	testCases := []struct {
		name        string
		filename    string
		expected    int
		expectError bool
	}{
		{
			name:     "valid migration filename",
			filename: "001_create_jobs_table.up.sql",
			expected: 1,
		},
		{
			name:        "missing underscore",
			filename:    "001",
			expectError: true,
		},
		{
			name:        "invalid version",
			filename:    "abc_create_jobs_table.up.sql",
			expectError: true,
		},
		{
			name:        "zero version",
			filename:    "000_create_jobs_table.up.sql",
			expectError: true,
		},
		{
			name:        "negative version",
			filename:    "-001_create_jobs_table.up.sql",
			expectError: true,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			version, err := getMigrationVersion(testCase.filename)

			if testCase.expectError {
				if err == nil {
					t.Fatal("expected an error, got nil")
				}
				return
			}

			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if version != testCase.expected {
				t.Fatalf(
					"expected version %d, got %d",
					testCase.expected,
					version,
				)
			}
		})
	}
}

func TestIsMigrationAppliedDatabaseError(t *testing.T) {
	db := setupMigrationTestDB(t)
	ctx := context.Background()

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("failed to begin transaction: %v", err)
	}
	defer tx.Rollback()

	_, err = isMigrationApplied(ctx, tx, 1)

	if err == nil {
		t.Fatal("expected error when schema_migrations table does not exist")
	}
}

func TestRollbackTransaction(t *testing.T) {
	db := setupMigrationTestDB(t)

	tx, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatalf("failed to begin transaction: %v", err)
	}

	if err := rollbackTransaction(tx); err != nil {
		t.Fatalf("expected rollback to succeed, got: %v", err)
	}

	if err := rollbackTransaction(tx); err != nil {
		t.Fatalf("expected repeated rollback to be ignored, got: %v", err)
	}
}

func TestGetMigrationFiles(t *testing.T) {
	migrationFS := fstest.MapFS{
		"003_third.up.sql": {
			Data: []byte("SELECT 3;"),
		},
		"001_first.up.sql": {
			Data: []byte("SELECT 1;"),
		},
		"002_second.down.sql": {
			Data: []byte("SELECT 2;"),
		},
		"notes.txt": {
			Data: []byte("not a migration"),
		},
		"nested": {
			Mode: fs.ModeDir,
		},
	}

	files, err := getMigrationFiles(migrationFS)
	if err != nil {
		t.Fatalf("failed to get migration files: %v", err)
	}

	expected := []string{
		"001_first.up.sql",
		"003_third.up.sql",
	}

	if len(files) != len(expected) {
		t.Fatalf("expected %d files, got %d", len(expected), len(files))
	}

	for i, filename := range expected {
		if files[i] != filename {
			t.Fatalf("expected %s, got %s", filename, files[i])
		}
	}
}

func TestGetMigrationFilesError(t *testing.T) {
	_, err := getMigrationFiles(failingDirectoryFS{})

	if err == nil {
		t.Fatal("expected error when reading migration directory")
	}
}

type failingDirectoryFS struct{}

func (failingDirectoryFS) Open(name string) (fs.File, error) {
	return nil, fs.ErrPermission
}

func TestRunMigrationsInvalidSQL(t *testing.T) {
	db := setupMigrationTestDB(t)

	migrationFS := fstest.MapFS{
		"001_invalid.up.sql": {
			Data: []byte("INVALID SQL STATEMENT;"),
		},
	}

	err := runMigrations(context.Background(), db, migrationFS)

	if err == nil {
		t.Fatal("expected error for invalid migration SQL")
	}

	var migrationCount int

	queryErr := db.QueryRow(
		"SELECT COUNT(*) FROM schema_migrations",
	).Scan(&migrationCount)

	if queryErr != nil {
		t.Fatalf("failed to count migrations: %v", queryErr)
	}

	if migrationCount != 0 {
		t.Fatalf("expected failed migration not to be recorded, got %d", migrationCount)
	}
}

func TestRunMigrationsReadFileError(t *testing.T) {
	db := setupMigrationTestDB(t)

	err := runMigrations(
		context.Background(),
		db,
		failingReadFS{},
	)

	if err == nil {
		t.Fatal("expected error when reading migration file")
	}
}

type failingReadFS struct{}

func (failingReadFS) Open(name string) (fs.File, error) {
	if name == "." {
		return &migrationDirectory{}, nil
	}

	return nil, fs.ErrNotExist
}

type migrationDirectory struct{}

func (migrationDirectory) Stat() (fs.FileInfo, error) {
	return migrationFileInfo{name: ".", mode: fs.ModeDir}, nil
}

func (migrationDirectory) Read([]byte) (int, error) {
	return 0, fs.ErrPermission
}

func (migrationDirectory) Close() error {
	return nil
}

func (migrationDirectory) ReadDir(count int) ([]fs.DirEntry, error) {
	entries := []fs.DirEntry{
		migrationDirEntry{name: "001_missing.up.sql"},
	}

	if count > 0 && count < len(entries) {
		return entries[:count], nil
	}

	return entries, nil
}

type migrationDirEntry struct {
	name string
}

func (entry migrationDirEntry) Name() string {
	return entry.name
}

func (migrationDirEntry) IsDir() bool {
	return false
}

func (migrationDirEntry) Type() fs.FileMode {
	return 0
}

func (entry migrationDirEntry) Info() (fs.FileInfo, error) {
	return migrationFileInfo{name: entry.name}, nil
}

type migrationFileInfo struct {
	name string
	mode fs.FileMode
}

func (info migrationFileInfo) Name() string {
	return info.name
}

func (info migrationFileInfo) Size() int64 {
	return 0
}

func (info migrationFileInfo) Mode() fs.FileMode {
	return info.mode
}

func (migrationFileInfo) ModTime() time.Time {
	return time.Time{}
}

func (info migrationFileInfo) IsDir() bool {
	return info.mode.IsDir()
}

func (migrationFileInfo) Sys() any {
	return nil
}

func TestRunMigrationsRecordError(t *testing.T) {
	db := setupMigrationTestDB(t)
	ctx := context.Background()

	err := createMigrationTable(ctx, db)
	if err != nil {
		t.Fatalf("failed to create migration table: %v", err)
	}

	_, err = db.ExecContext(ctx, `
		CREATE TRIGGER fail_migration_record
		BEFORE INSERT ON schema_migrations
		BEGIN
			SELECT RAISE(ABORT, 'forced migration record failure');
		END;
	`)
	if err != nil {
		t.Fatalf("failed to create trigger: %v", err)
	}

	migrationFS := fstest.MapFS{
		"001_create_example.up.sql": {
			Data: []byte("CREATE TABLE example (id INTEGER);"),
		},
	}

	err = runMigrations(ctx, db, migrationFS)
	if err == nil {
		t.Fatal("expected error when recording migration")
	}

	var tableExists bool

	err = db.QueryRowContext(ctx, `
		SELECT EXISTS(
			SELECT 1 FROM sqlite_master
			WHERE type = 'table' AND name = 'example'
		)
	`).Scan(&tableExists)

	if err != nil {
		t.Fatalf("failed to check example table: %v", err)
	}

	if tableExists {
		t.Fatal("expected migration transaction to roll back")
	}
}

func TestRunMigrationsInvalidVersion(t *testing.T) {
	db := setupMigrationTestDB(t)

	migrationFS := fstest.MapFS{
		"abc_invalid.up.sql": {
			Data: []byte("SELECT 1;"),
		},
	}

	err := runMigrations(context.Background(), db, migrationFS)

	if err == nil {
		t.Fatal("expected error for invalid migration version")
	}
}

func TestRunMigrationsStatusCheckError(t *testing.T) {
	db := setupMigrationTestDB(t)
	ctx := context.Background()

	_, err := db.ExecContext(ctx, `
		CREATE TABLE schema_migrations (
			id INTEGER PRIMARY KEY
		)
	`)
	if err != nil {
		t.Fatalf("failed to create malformed migration table: %v", err)
	}

	migrationFS := fstest.MapFS{
		"001_create_example.up.sql": {
			Data: []byte("CREATE TABLE example (id INTEGER);"),
		},
	}

	err = runMigrations(ctx, db, migrationFS)

	if err == nil {
		t.Fatal("expected error when checking migration status")
	}
}

var _ fs.FS = failingDirectoryFS{}
var _ fs.FS = failingReadFS{}
var _ fs.ReadDirFile = migrationDirectory{}
var _ fs.DirEntry = migrationDirEntry{}
var _ fs.FileInfo = migrationFileInfo{}
