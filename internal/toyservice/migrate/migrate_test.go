package migrate_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"net/url"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/Wintersta7e/stutter/internal/toyservice/migrate"
)

const envPostgres = "STUTTER_TEST_POSTGRES"

// scratchDatabase creates a database of its own on the test server and returns a DSN naming it. The
// migrate job sets a database-level search_path, so it must never run against the shared database
// every other test reads.
func scratchDatabase(t *testing.T) string {
	t.Helper()

	dsn := os.Getenv(envPostgres)
	if dsn == "" {
		t.Skipf("%s is not set; skipping the test that needs a real database", envPostgres)
	}

	var raw [8]byte

	_, _ = rand.Read(raw[:])
	name := "toymigrate_" + hex.EncodeToString(raw[:])

	admin, err := pgx.Connect(t.Context(), dsn)
	if err != nil {
		t.Fatalf("connect to %s: %v", envPostgres, err)
	}

	defer func() { _ = admin.Close(t.Context()) }()

	if _, err = admin.Exec(t.Context(), "CREATE DATABASE "+pgx.Identifier{name}.Sanitize()); err != nil {
		t.Fatalf("create the scratch database: %v", err)
	}

	// The test's context is cancelled before its cleanups run.
	cleanupCtx := context.WithoutCancel(t.Context())

	t.Cleanup(func() {
		conn, connErr := pgx.Connect(cleanupCtx, dsn)
		if connErr != nil {
			t.Errorf("connect to drop %s: %v", name, connErr)

			return
		}

		defer func() { _ = conn.Close(cleanupCtx) }()

		if _, dropErr := conn.Exec(cleanupCtx,
			"DROP DATABASE IF EXISTS "+pgx.Identifier{name}.Sanitize()+" WITH (FORCE)"); dropErr != nil {
			t.Errorf("drop %s: %v", name, dropErr)
		}
	})

	parsed, err := url.Parse(dsn)
	if err != nil {
		t.Fatalf("parse %s: %v", envPostgres, err)
	}

	parsed.Path = "/" + name

	return parsed.String()
}

func noEnv(string) string { return "" }

func TestMigrateBuildsTheSchemaAndSetsTheSearchPath(t *testing.T) {
	t.Parallel()

	dsn := scratchDatabase(t)

	var log bytes.Buffer
	if err := migrate.Run(t.Context(), dsn, noEnv, &log); err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	conn, err := pgx.Connect(t.Context(), dsn)
	if err != nil {
		t.Fatalf("connect after the migration: %v", err)
	}

	defer func() { _ = conn.Close(t.Context()) }()

	var tables int
	if err := conn.QueryRow(t.Context(),
		`SELECT count(*) FROM information_schema.tables WHERE table_schema = 'toy'`).Scan(&tables); err != nil {
		t.Fatalf("count the tables: %v", err)
	}

	const wantTables = 7
	if tables != wantTables {
		t.Errorf("schema toy holds %d tables, want %d", tables, wantTables)
	}

	var seeded int
	if err := conn.QueryRow(t.Context(),
		`SELECT count(*) FROM toy.stock WHERE sku IN ('SKU-RMW', 'SKU-CLAIM', 'SKU-KEYED')`).Scan(&seeded); err != nil {
		t.Fatalf("count the seeded rows: %v", err)
	}

	const wantSeeded = 3
	if seeded != wantSeeded {
		t.Errorf("seeded stock rows = %d, want %d", seeded, wantSeeded)
	}

	var searchPath string
	if err := conn.QueryRow(t.Context(), `SHOW search_path`).Scan(&searchPath); err != nil {
		t.Fatalf("read the search path: %v", err)
	}

	if searchPath != "toy, public" {
		t.Errorf("a new connection's search_path = %q, want %q", searchPath, "toy, public")
	}
}

func TestMigrateFailsLoudlyWhenAsked(t *testing.T) {
	t.Parallel()

	const sentinel = "migrate-sentinel-7f3a"

	env := map[string]string{"MIGRATE_FAIL": "1", "MIGRATE_SENTINEL": sentinel}

	var log bytes.Buffer

	// No database is reached: the failure is asked for before any connection.
	err := migrate.Run(t.Context(), "postgres://nobody@127.0.0.1:1/none", func(k string) string { return env[k] },
		&log)
	if err == nil {
		t.Fatal("Run() with MIGRATE_FAIL=1 returned nil, want an error")
	}

	if !bytes.Contains(log.Bytes(), []byte(sentinel)) {
		t.Errorf("the log %q does not carry the sentinel", log.String())
	}
}
