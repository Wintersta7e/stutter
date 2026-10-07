package toyservice

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"

	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go"

	"github.com/Wintersta7e/stutter/internal/replay"
	"github.com/Wintersta7e/stutter/internal/toy"
	"github.com/Wintersta7e/stutter/internal/toyservice/line"
)

// maxReply bounds what the service reads of an external reply.
const maxReply = 1 << 16

// seenReply is the rates service's answer for an order it has already quoted.
const seenReply = "seen"

// errNeverFed means a delivery reached the consumer no corpus message is meant to reach.
var errNeverFed = errors.New("the uncovered consumer was handed a message")

// Delivery is one message as a consumer receives it.
type Delivery struct {
	Header       nats.Header
	Payload      []byte
	Seq          uint64
	NumDelivered uint64
}

// Deps is everything a handler reaches. Each consumer has its own database connections: a
// connection serves one statement at a time.
type Deps struct {
	PG          *pgx.Conn
	PG2         *pgx.Conn
	HTTP        *http.Client
	Claims      *Claims
	Toy         *toy.Consumer
	Line        string
	RatesURL    string
	StockURL    string
	ReverseName string
	Knobs       Knobs
}

// Handler applies one delivery.
type Handler func(ctx context.Context, d Delivery, deps *Deps) error

// decode reads a delivery's order.
func decode(d Delivery) (toy.Order, error) {
	var o toy.Order
	if err := json.Unmarshal(d.Payload, &o); err != nil {
		return toy.Order{}, fmt.Errorf("decode message %d: %w", d.Seq, err)
	}

	return o, nil
}

// lineIncr increments the line counter, from a client that half-closes when the knob says so.
func lineIncr(ctx context.Context, deps *Deps) (int, error) {
	if deps.Knobs.LineHalfClose {
		return line.IncrHalfClosed(ctx, deps.Line) //nolint:wrapcheck // planted names the line call.
	}

	return line.Incr(ctx, deps.Line) //nolint:wrapcheck // planted names the line call.
}

// planted is the read-modify-write the toy exists to catch: the new quantity is computed from the
// one read, and every write carries a value the database or a dependency handed back — a sequence
// id, the inserting transaction, the database's search_path, the line counter — so a reset that
// restores less than all of that state changes what it writes.
func planted(ctx context.Context, d Delivery, deps *Deps) error {
	o, err := decode(d)
	if err != nil {
		return err
	}

	var qty int
	if err = deps.PG.QueryRow(ctx, `SELECT qty FROM toy.stock WHERE sku = $1`, o.SKU).Scan(&qty); err != nil {
		return fmt.Errorf("planted: read stock: %w", err)
	}

	if _, err = deps.PG.Exec(ctx, `UPDATE toy.stock SET qty = $1 WHERE sku = $2`, qty-o.Qty, o.SKU); err != nil {
		return fmt.Errorf("planted: write stock: %w", err)
	}

	var (
		id   int64
		txid string
	)

	if err = deps.PG.QueryRow(ctx, `INSERT INTO toy.movements (sku, delta) VALUES ($1, $2) RETURNING id, xmin::text`,
		o.SKU, -o.Qty).Scan(&id, &txid); err != nil {
		return fmt.Errorf("planted: record the movement: %w", err)
	}

	var searchPath string
	if err = deps.PG.QueryRow(ctx, `SHOW search_path`).Scan(&searchPath); err != nil {
		return fmt.Errorf("planted: read the search path: %w", err)
	}

	counter, err := lineIncr(ctx, deps)
	if err != nil {
		return fmt.Errorf("planted: %w", err)
	}

	if _, err := deps.PG.Exec(ctx, `UPDATE toy.movements SET search_path = $1, counter = $2, txid = $3 WHERE id = $4`,
		searchPath, counter, txid, id); err != nil {
		return fmt.Errorf("planted: complete the movement: %w", err)
	}

	if deps.PG2 == nil {
		return nil
	}

	if _, err := deps.PG2.Exec(ctx, `INSERT INTO toy.movements (sku, delta) VALUES ($1, $2)`, o.SKU,
		-o.Qty); err != nil {
		return fmt.Errorf("planted: record the movement in the second database: %w", err)
	}

	return nil
}

// idempotent is the control: a price is recorded once per order, and only a delivery that recorded
// it goes on to write the service's own name.
func idempotent(ctx context.Context, d Delivery, deps *Deps) error {
	o, err := decode(d)
	if err != nil {
		return err
	}

	rows, err := deps.PG.Query(ctx,
		`INSERT INTO toy.prices (order_id, sku, price) VALUES ($1, $2, $3) ON CONFLICT (order_id) DO NOTHING
		RETURNING order_id`, o.OrderID, o.SKU, o.Qty)
	if err != nil {
		return fmt.Errorf("idempotent: record the price: %w", err)
	}

	inserted, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return fmt.Errorf("idempotent: record the price: %w", err)
	}

	if len(inserted) == 0 {
		return nil
	}

	if _, err := deps.PG.Exec(ctx, `INSERT INTO toy.hosts (order_id, host) VALUES ($1, $2)`, o.OrderID,
		deps.ReverseName); err != nil {
		return fmt.Errorf("idempotent: record the host: %w", err)
	}

	return nil
}

// kvGuarded is the toy's own non-idempotent handler, the yardstick, behind a claim on the message's
// stream sequence in the bus's key/value store: a redelivery finds the claim taken and does nothing.
func kvGuarded(ctx context.Context, d Delivery, deps *Deps) error {
	claimed, err := deps.Claims.Claim(ctx, d.Seq)
	if err != nil || !claimed {
		return err
	}

	message := replay.Message{Subject: toy.SubjectOrderCreated, Payload: d.Payload, Seq: d.Seq}
	if err := deps.Toy.Handle(ctx, message); err != nil {
		return fmt.Errorf("kvguard: %w", err)
	}

	return nil
}

// httpGuarded asks the rates service whether the order was seen, and writes both external replies:
// its guard is an answer from a dependency Stutter stubs.
func httpGuarded(ctx context.Context, d Delivery, deps *Deps) error {
	o, err := decode(d)
	if err != nil {
		return err
	}

	seen, err := fetch(ctx, deps.HTTP, deps.RatesURL+"/v1/seen/"+o.OrderID)
	if err != nil || seen == seenReply {
		return err
	}

	level, err := fetch(ctx, deps.HTTP, deps.StockURL+"/v1/level/"+o.SKU)
	if err != nil {
		return err
	}

	if err := extras(ctx, d, deps); err != nil {
		return err
	}

	if _, err := deps.PG.Exec(ctx, `INSERT INTO toy.quotes (order_id, seen, level) VALUES ($1, $2, $3)`,
		o.OrderID, seen, level); err != nil {
		return fmt.Errorf("httpguard: record the quote: %w", err)
	}

	return nil
}

// extras are httpguard's variant calls: a sibling service, and a mail server on a redelivery.
func extras(ctx context.Context, d Delivery, deps *Deps) error {
	if deps.Knobs.CallSibling != "" {
		if _, err := fetch(ctx, deps.HTTP, deps.Knobs.CallSibling); err != nil {
			return err
		}
	}

	if deps.Knobs.SMTPOnRedelivery == "" || d.NumDelivered < 2 {
		return nil
	}

	var dialer net.Dialer

	conn, err := dialer.DialContext(ctx, "tcp", deps.Knobs.SMTPOnRedelivery)
	if err != nil {
		return fmt.Errorf("httpguard: dial the mail server: %w", err)
	}

	return conn.Close() //nolint:wrapcheck // closing a connection nothing was sent on.
}

// fetch GETs url and returns the body.
func fetch(ctx context.Context, client *http.Client, url string) (string, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, url, http.NoBody)
	if err != nil {
		return "", fmt.Errorf("httpguard: build the request: %w", err)
	}

	response, err := client.Do(request)
	if err != nil {
		return "", fmt.Errorf("httpguard: call the external service: %w", err)
	}

	defer func() { _ = response.Body.Close() }()

	body, err := io.ReadAll(io.LimitReader(response.Body, maxReply))
	if err != nil {
		return "", fmt.Errorf("httpguard: read the reply: %w", err)
	}

	return string(body), nil
}

// headerGuarded dedupes on the message's Idempotency-Key header; a message without one is applied
// every time it is delivered.
func headerGuarded(ctx context.Context, d Delivery, deps *Deps) error {
	o, err := decode(d)
	if err != nil {
		return err
	}

	if key := d.Header.Get("Idempotency-Key"); key != "" {
		rows, err := deps.PG.Query(ctx,
			`INSERT INTO toy.dedupe (key) VALUES ($1) ON CONFLICT (key) DO NOTHING RETURNING key`, key)
		if err != nil {
			return fmt.Errorf("headerguard: claim the key: %w", err)
		}

		claimed, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return fmt.Errorf("headerguard: claim the key: %w", err)
		}

		if len(claimed) == 0 {
			return nil
		}
	}

	if _, err := deps.PG.Exec(ctx, `UPDATE toy.stock SET qty = qty - $1 WHERE sku = $2`, o.Qty, o.SKU); err != nil {
		return fmt.Errorf("headerguard: reserve stock: %w", err)
	}

	return nil
}

// uncovered admits no corpus message; a delivery reaching it is a fixture fault.
func uncovered(_ context.Context, d Delivery, _ *Deps) error {
	return fmt.Errorf("uncovered: %w (sequence %d)", errNeverFed, d.Seq)
}
