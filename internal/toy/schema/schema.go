// Package schema is the one statement of the toy's tables and starting stock, shared by the toy's
// own setup and by any job that seeds a database for it, so the two cannot drift apart.
package schema

// StartingQty is the stock level every run begins from.
const StartingQty = 14

// Statements returns the statements that create the toy's tables. Each is safe to run again.
func Statements() []string {
	return []string{
		`CREATE TABLE IF NOT EXISTS stock (sku TEXT PRIMARY KEY, qty INTEGER NOT NULL)`,
		`CREATE TABLE IF NOT EXISTS audit (id TEXT PRIMARY KEY, order_id TEXT NOT NULL, at TIMESTAMPTZ NOT NULL)`,
	}
}
