// Package migrate is the toy compose project's database job: it creates the toy's schema, seeds
// the rows its handlers read, and sets a database-level search path, so every part of the starting
// state a handler depends on lives in the database and a reset that loses any of it shows.
//
// It never touches the bus, and it connects exactly once: a database that is not ready yet must
// fail the job, never be waited out by a retry here.
package migrate

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/jackc/pgx/v5"

	"github.com/Wintersta7e/stutter/internal/toy/schema"
)

// errAsked means the job failed because its environment asked it to.
var errAsked = errors.New("migrate: failing as MIGRATE_FAIL asks")

// SeededSKUs are the stock rows the handlers read.
func SeededSKUs() []string {
	return []string{"SKU-RMW", "SKU-CLAIM", "SKU-KEYED"}
}

// tables are the handlers' tables beyond the toy's own two.
func tables() []string {
	return []string{
		`CREATE TABLE IF NOT EXISTS movements (id BIGSERIAL PRIMARY KEY, sku TEXT NOT NULL, delta INTEGER NOT NULL,
			search_path TEXT, counter INTEGER, txid TEXT)`,
		`CREATE TABLE IF NOT EXISTS prices (order_id TEXT PRIMARY KEY, sku TEXT NOT NULL, price INTEGER NOT NULL)`,
		`CREATE TABLE IF NOT EXISTS hosts (order_id TEXT PRIMARY KEY, host TEXT NOT NULL)`,
		`CREATE TABLE IF NOT EXISTS quotes (id BIGSERIAL PRIMARY KEY, order_id TEXT NOT NULL, seen TEXT NOT NULL,
			level TEXT NOT NULL)`,
		`CREATE TABLE IF NOT EXISTS dedupe (key TEXT PRIMARY KEY)`,
	}
}

// Run migrates the database dsn names. MIGRATE_FAIL=1 in getenv makes it write MIGRATE_SENTINEL's
// value to logw and fail before connecting: the one value from its environment it ever writes.
func Run(ctx context.Context, dsn string, getenv func(string) string, logw io.Writer) error {
	if getenv("MIGRATE_FAIL") == "1" {
		_, _ = fmt.Fprintf(logw, "migrate: failing as asked: %s\n", getenv("MIGRATE_SENTINEL"))

		return errAsked
	}

	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return fmt.Errorf("migrate: connect: %w", err)
	}

	defer func() { _ = conn.Close(ctx) }()

	statements := append([]string{`CREATE SCHEMA IF NOT EXISTS toy`, `SET search_path = toy`},
		schema.Statements()...)
	statements = append(statements, tables()...)

	for _, statement := range statements {
		if _, err := conn.Exec(ctx, statement); err != nil {
			return fmt.Errorf("migrate: %q: %w", statement, err)
		}
	}

	for _, sku := range SeededSKUs() {
		if _, err := conn.Exec(ctx, `INSERT INTO toy.stock (sku, qty) VALUES ($1, $2) ON CONFLICT (sku) DO NOTHING`,
			sku, schema.StartingQty); err != nil {
			return fmt.Errorf("migrate: seed %s: %w", sku, err)
		}
	}

	var database string
	if err := conn.QueryRow(ctx, `SELECT current_database()`).Scan(&database); err != nil {
		return fmt.Errorf("migrate: read the database name: %w", err)
	}

	// A setting on the database, not the session: every later connection inherits it, and a copy
	// of the database that does not carry it over changes what the handlers write.
	if _, err := conn.Exec(ctx,
		"ALTER DATABASE "+pgx.Identifier{database}.Sanitize()+" SET search_path = toy, public"); err != nil {
		return fmt.Errorf("migrate: set the database search path: %w", err)
	}

	return nil
}
