package toyservice_test

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"html"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/Wintersta7e/stutter/internal/toy"
	"github.com/Wintersta7e/stutter/internal/toyservice"
	"github.com/Wintersta7e/stutter/internal/toyservice/line"
	"github.com/Wintersta7e/stutter/internal/toyservice/migrate"
)

const envPostgres = "STUTTER_TEST_POSTGRES"

// statement is one statement a traced connection ran.
type statement struct {
	SQL  string
	Tag  string
	Args []any
}

// tracer records every statement a connection runs, with its arguments and command tag.
type tracer struct {
	ran []statement
	mu  sync.Mutex
}

type traceKey struct{}

func (*tracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	return context.WithValue(ctx, traceKey{}, statement{SQL: data.SQL, Args: data.Args})
}

func (tr *tracer) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryEndData) {
	started, ok := ctx.Value(traceKey{}).(statement)
	if !ok {
		return
	}

	started.Tag = data.CommandTag.String()

	tr.mu.Lock()
	tr.ran = append(tr.ran, started)
	tr.mu.Unlock()
}

// take returns what ran since the last take.
func (tr *tracer) take() []statement {
	tr.mu.Lock()
	defer tr.mu.Unlock()

	ran := tr.ran
	tr.ran = nil

	return ran
}

// scratchDatabase creates a migrated database of its own and returns its DSN. The migration sets a
// database-level search_path, so it never runs against the shared database.
func scratchDatabase(t *testing.T) string {
	t.Helper()

	dsn := os.Getenv(envPostgres)
	if dsn == "" {
		t.Skipf("%s is not set; skipping the test that needs a real database", envPostgres)
	}

	var raw [8]byte

	_, _ = rand.Read(raw[:])
	name := "toyservice_" + hex.EncodeToString(raw[:])

	admin, err := pgx.Connect(t.Context(), dsn)
	if err != nil {
		t.Fatalf("connect to %s: %v", envPostgres, err)
	}

	defer func() { _ = admin.Close(t.Context()) }()

	if _, err = admin.Exec(t.Context(), "CREATE DATABASE "+pgx.Identifier{name}.Sanitize()); err != nil {
		t.Fatalf("create the scratch database: %v", err)
	}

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

	if err := migrate.Run(t.Context(), parsed.String(), func(string) string { return "" }, io.Discard); err != nil {
		t.Fatalf("migrate the scratch database: %v", err)
	}

	return parsed.String()
}

// embeddedBus starts a real JetStream server with its monitoring endpoint.
func embeddedBus(t *testing.T) *server.Server {
	t.Helper()

	bus, err := server.NewServer(&server.Options{
		Host:      "127.0.0.1",
		Port:      server.RANDOM_PORT,
		HTTPHost:  "127.0.0.1",
		HTTPPort:  server.RANDOM_PORT,
		JetStream: true,
		StoreDir:  t.TempDir(),
		NoLog:     true,
		NoSigs:    true,
	})
	if err != nil {
		t.Fatalf("server.NewServer() error = %v", err)
	}

	bus.Start()

	t.Cleanup(func() {
		bus.Shutdown()
		bus.WaitForShutdown()
	})

	if !bus.ReadyForConnections(10 * time.Second) {
		t.Fatal("the embedded bus was not ready for connections")
	}

	return bus
}

// jetStream opens a JetStream context on url for the test.
//
//nolint:ireturn // the client library models a JetStream context as an interface.
func jetStream(t *testing.T, busURL string) jetstream.JetStream {
	t.Helper()

	conn, err := nats.Connect(busURL)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(conn.Close)

	js, err := jetstream.New(conn)
	if err != nil {
		t.Fatal(err)
	}

	return js
}

// lineServer starts an in-process line server seeded to 41 and returns its address.
func lineServer(t *testing.T) string {
	t.Helper()

	var config net.ListenConfig

	ln, err := config.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	finished := make(chan struct{})

	go func() {
		defer close(finished)

		if err := line.Serve(ctx, ln, t.TempDir(), line.Options{}); err != nil {
			t.Errorf("the line server stopped: %v", err)
		}
	}()

	t.Cleanup(func() {
		cancel()
		<-finished
	})

	if err := line.Seed(t.Context(), ln.Addr().String(), 41); err != nil {
		t.Fatalf("seed the line server: %v", err)
	}

	return ln.Addr().String()
}

// externals stands up the two external HTTP services and a client that reaches them under their
// logical names; rates answers "seen" for any order whose id ends in -seen.
func externals(t *testing.T) *http.Client {
	t.Helper()

	rates := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "-seen") {
			fmt.Fprint(w, "seen")

			return
		}

		fmt.Fprint(w, "unseen")
	}))
	t.Cleanup(rates.Close)

	stock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// The level names the SKU the path asked about, so the test can see which reply was stored.
		fmt.Fprint(w, "level-for-"+html.EscapeString(strings.TrimPrefix(r.URL.Path, "/v1/level/")))
	}))
	t.Cleanup(stock.Close)

	routes := map[string]string{
		"rates.example.test:443": rates.Listener.Addr().String(),
		"stock.example.test:80":  stock.Listener.Addr().String(),
	}

	transport, ok := rates.Client().Transport.(*http.Transport)
	if !ok {
		t.Fatal("the TLS test server's client has no *http.Transport")
	}

	transport = transport.Clone()
	transport.TLSClientConfig.ServerName = "example.com"

	var dialer net.Dialer

	transport.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		// A logical name reaches its test service; anything else, a monitor or a registry the test
		// started, is dialled as given.
		if mapped, ok := routes[addr]; ok {
			addr = mapped
		}

		return dialer.DialContext(ctx, network, addr)
	}
	transport.DialTLSContext = nil
	transport.TLSClientConfig.MinVersion = tls.VersionTLS12

	return &http.Client{Transport: transport, Timeout: 10 * time.Second}
}

// rig is one handler under test with everything it reaches.
type rig struct {
	deps   *toyservice.Deps
	trace  *tracer
	direct *pgx.Conn
}

// newRig wires a traced connection to a migrated scratch database, a KV guard on an embedded bus, a
// line server and the external services.
func newRig(t *testing.T) *rig {
	t.Helper()

	dsn := scratchDatabase(t)
	trace := &tracer{}

	config, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}

	config.Tracer = trace

	traced, err := pgx.ConnectConfig(t.Context(), config)
	if err != nil {
		t.Fatalf("connect the traced connection: %v", err)
	}

	cleanupCtx := context.WithoutCancel(t.Context())
	t.Cleanup(func() { _ = traced.Close(cleanupCtx) })

	direct, err := pgx.Connect(t.Context(), dsn)
	if err != nil {
		t.Fatalf("connect the direct connection: %v", err)
	}

	t.Cleanup(func() { _ = direct.Close(cleanupCtx) })

	bus := embeddedBus(t)

	claims, err := toyservice.OpenClaims(t.Context(), jetStream(t, bus.ClientURL()))
	if err != nil {
		t.Fatalf("OpenClaims() error = %v", err)
	}

	yardstick, err := toy.Connect(t.Context(), dsn)
	if err != nil {
		t.Fatalf("toy.Connect() error = %v", err)
	}

	t.Cleanup(func() { yardstick.Close(cleanupCtx) })

	return &rig{
		deps: &toyservice.Deps{
			PG: traced, Line: lineServer(t), HTTP: externals(t), Claims: claims, Toy: yardstick,
			RatesURL: "https://rates.example.test", StockURL: "http://stock.example.test", ReverseName: "toy-host",
		},
		trace:  trace,
		direct: direct,
	}
}

// consumer returns the named consumer.
func consumer(t *testing.T, name string) toyservice.Consumer {
	t.Helper()

	for _, c := range toyservice.Consumers() {
		if c.Name == name {
			return c
		}
	}

	t.Fatalf("no consumer named %s", name)

	return toyservice.Consumer{}
}

// order is a message payload.
func order(t *testing.T, id, sku string, qty int) []byte {
	t.Helper()

	payload, err := json.Marshal(toy.Order{OrderID: id, SKU: sku, Qty: qty})
	if err != nil {
		t.Fatal(err)
	}

	return payload
}

// apply runs the consumer's handler for d and fails the test on an error.
func (r *rig) apply(t *testing.T, c toyservice.Consumer, d toyservice.Delivery) {
	t.Helper()

	if err := c.Handle(t.Context(), d, r.deps); err != nil {
		t.Fatalf("%s: Handle() error = %v", c.Name, err)
	}
}

// qty reads a SKU's stock directly.
func (r *rig) qty(t *testing.T, sku string) int {
	t.Helper()

	var qty int
	if err := r.direct.QueryRow(t.Context(), `SELECT qty FROM toy.stock WHERE sku = $1`, sku).Scan(&qty); err != nil {
		t.Fatalf("read the stock of %s: %v", sku, err)
	}

	return qty
}

// movement is one row the planted handler wrote.
type movement struct {
	SearchPath string
	TxID       string
	ID         int64
	Counter    int
}

func TestThePlantedHandlerRevealsState(t *testing.T) {
	t.Parallel()

	r := newRig(t)
	planted := consumer(t, "planted")
	d := toyservice.Delivery{Seq: 1, NumDelivered: 1, Payload: order(t, "ord-rmw-1", "SKU-RMW", 2)}

	r.apply(t, planted, d)

	ran := r.trace.take()

	updates := slices.IndexFunc(ran, func(s statement) bool {
		return strings.HasPrefix(s.SQL, "UPDATE toy.stock")
	})
	if updates < 0 {
		t.Fatalf("the planted handler ran no UPDATE of toy.stock: %v", ran)
	}

	if got, want := ran[updates].Args[0], toy.StartingQty-2; got != want {
		t.Errorf("the UPDATE's computed quantity = %v, want the read value minus the order: %d", got, want)
	}

	if strings.Contains(ran[updates].SQL, "qty -") {
		t.Errorf("the UPDATE computes in SQL, so a stale read cannot show: %s", ran[updates].SQL)
	}

	d.NumDelivered = 2
	r.apply(t, planted, d)

	rows, err := r.direct.Query(t.Context(),
		`SELECT id, search_path, counter, txid FROM toy.movements ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}

	moves, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (movement, error) {
		var m movement

		return m, row.Scan(&m.ID, &m.SearchPath, &m.Counter, &m.TxID)
	})
	if err != nil {
		t.Fatalf("read the movements: %v", err)
	}

	if len(moves) != 2 {
		t.Fatalf("two applications wrote %d movements, want 2", len(moves))
	}

	first, second := moves[0], moves[1]
	if first.ID == second.ID || first.TxID == second.TxID || first.Counter == second.Counter {
		t.Errorf("two applications wrote the same id, txid or counter: %+v, %+v", first, second)
	}

	if first.SearchPath != "toy, public" || first.Counter != 42 {
		t.Errorf("the first movement = %+v, want search_path %q and counter 42", first, "toy, public")
	}

	if got := r.qty(t, "SKU-RMW"); got != toy.StartingQty-4 {
		t.Errorf("stock after two applications = %d, want %d", got, toy.StartingQty-4)
	}
}

func TestTheIdempotentControlWritesOnlyAfterAChange(t *testing.T) {
	t.Parallel()

	r := newRig(t)
	idempotent := consumer(t, "idempotent")
	d := toyservice.Delivery{Seq: 2, NumDelivered: 1, Payload: order(t, "ord-set-1", "SKU-SET", 5)}

	r.apply(t, idempotent, d)

	if first := r.trace.take(); len(first) != 2 {
		t.Fatalf("the first application ran %d statements, want 2: %v", len(first), first)
	}

	d.NumDelivered = 2
	r.apply(t, idempotent, d)

	second := r.trace.take()
	if len(second) != 1 {
		t.Fatalf("the second application ran %d statements, want exactly 1: %v", len(second), second)
	}

	if second[0].Tag != "INSERT 0 0" {
		t.Errorf("the second application's one statement changed something: tag %q", second[0].Tag)
	}

	var host string
	if err := r.direct.QueryRow(t.Context(), `SELECT host FROM toy.hosts WHERE order_id = 'ord-set-1'`).
		Scan(&host); err != nil || host != "toy-host" {
		t.Errorf("the stored host = %q, %v; want the service's reverse name", host, err)
	}
}

func TestTheKVGuardedControlReusesTheToyYardstick(t *testing.T) {
	t.Parallel()

	r := newRig(t)
	kvguard := consumer(t, "kvguard")
	d := toyservice.Delivery{Seq: 3, NumDelivered: 1, Payload: order(t, "ord-claim-1", "SKU-CLAIM", 3)}

	r.apply(t, kvguard, d)

	d.NumDelivered = 2
	r.apply(t, kvguard, d)

	if got := r.qty(t, "SKU-CLAIM"); got != toy.StartingQty-3 {
		t.Errorf("stock after a guarded redelivery = %d, want one decrement: %d", got, toy.StartingQty-3)
	}

	claimed, err := r.deps.Claims.Claim(t.Context(), 3)
	if err != nil || claimed {
		t.Errorf("the claim on sequence 3 = %v, %v; want it already taken by the first application", claimed, err)
	}
}

func TestTheHTTPGuardedConsumerWritesItsReplies(t *testing.T) {
	t.Parallel()

	r := newRig(t)
	httpguard := consumer(t, "httpguard")

	r.apply(t, httpguard, toyservice.Delivery{
		Seq: 4, NumDelivered: 1, Payload: order(t, "ord-quote-1", "SKU-QUOTE", 1),
	})

	var seen, level string
	if err := r.direct.QueryRow(t.Context(),
		`SELECT seen, level FROM toy.quotes WHERE order_id = 'ord-quote-1'`).Scan(&seen, &level); err != nil {
		t.Fatalf("read the quote: %v", err)
	}

	if seen != "unseen" || level != "level-for-SKU-QUOTE" {
		t.Errorf("the quote holds seen=%q level=%q, want both replies", seen, level)
	}

	r.trace.take()
	r.apply(t, httpguard, toyservice.Delivery{
		Seq: 5, NumDelivered: 1, Payload: order(t, "ord-quote-seen", "SKU-QUOTE", 1),
	})

	if ran := r.trace.take(); len(ran) != 0 {
		t.Errorf("a seen order still ran %d statements, want 0: %v", len(ran), ran)
	}
}

func TestTheHeaderGuardKeysOnTheSidecarHeader(t *testing.T) {
	t.Parallel()

	r := newRig(t)
	headerguard := consumer(t, "headerguard")
	keyed := toyservice.Delivery{
		Seq: 5, NumDelivered: 1, Payload: order(t, "ord-keyed-1", "SKU-KEYED", 1),
		Header: nats.Header{"Idempotency-Key": []string{"ord-keyed-1"}},
	}

	r.apply(t, headerguard, keyed)

	keyed.NumDelivered = 2
	r.apply(t, headerguard, keyed)

	if got := r.qty(t, "SKU-KEYED"); got != toy.StartingQty-1 {
		t.Errorf("stock after a keyed redelivery = %d, want one decrement: %d", got, toy.StartingQty-1)
	}

	unkeyed := toyservice.Delivery{Seq: 6, NumDelivered: 1, Payload: order(t, "ord-keyed-2", "SKU-KEYED", 1)}
	r.apply(t, headerguard, unkeyed)
	r.apply(t, headerguard, unkeyed)

	if got := r.qty(t, "SKU-KEYED"); got != toy.StartingQty-3 {
		t.Errorf("stock after two unkeyed applications = %d, want two more decrements: %d", got,
			toy.StartingQty-3)
	}
}

func TestTheUncoveredConsumerIsNeverFed(t *testing.T) {
	t.Parallel()

	uncovered := consumer(t, "uncovered")

	err := uncovered.Handle(t.Context(), toyservice.Delivery{Seq: 1, NumDelivered: 1}, &toyservice.Deps{})
	if err == nil || !strings.Contains(err.Error(), "uncovered") {
		t.Errorf("Handle() = %v, want an error naming the consumer", err)
	}
}

func TestEveryConsumerCarriesTheFixtureConfig(t *testing.T) {
	t.Parallel()

	consumers := toyservice.Consumers()

	names := make([]string, 0, len(consumers))
	subjects := map[string]bool{}

	for _, c := range consumers {
		names = append(names, c.Name)
		subjects[c.Subject] = true

		config := c.Config(toyservice.Knobs{})
		if config.Durable != c.Name || config.FilterSubject != c.Subject || len(config.FilterSubjects) != 0 {
			t.Errorf("%s: durable %q, filter %q %v; want the name and one subject", c.Name, config.Durable,
				config.FilterSubject, config.FilterSubjects)
		}

		if config.AckPolicy != jetstream.AckExplicitPolicy || config.MaxDeliver != 5 ||
			config.MaxAckPending != 10 || config.AckWait != 0 ||
			!slices.Equal(config.BackOff, []time.Duration{time.Second, 2 * time.Second}) {
			t.Errorf("%s: config %+v, want AckExplicit, MaxDeliver 5, MaxAckPending 10, BackOff [1s 2s]",
				c.Name, config)
		}
	}

	want := []string{"headerguard", "httpguard", "idempotent", "kvguard", "planted", "uncovered"}
	if !slices.Equal(names, want) {
		t.Errorf("consumers = %v, want %v in name order", names, want)
	}

	if len(subjects) != len(want) {
		t.Errorf("%d distinct subjects for %d consumers, want one each", len(subjects), len(want))
	}
}

func TestARefusedClaimReadsNothing(t *testing.T) {
	t.Parallel()

	bus := embeddedBus(t)
	js := jetStream(t, bus.ClientURL())

	claims, err := toyservice.OpenClaims(t.Context(), js)
	if err != nil {
		t.Fatalf("OpenClaims() error = %v", err)
	}

	watcher, err := nats.Connect(bus.ClientURL())
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(watcher.Close)

	var reads, requests atomic.Int32

	if _, err = watcher.Subscribe("$JS.API.>", func(m *nats.Msg) {
		requests.Add(1)

		if strings.Contains(m.Subject, ".GET.") {
			reads.Add(1)
		}
	}); err != nil {
		t.Fatal(err)
	}

	if err = watcher.Flush(); err != nil {
		t.Fatal(err)
	}

	first, err := claims.Claim(t.Context(), 7)
	if err != nil || !first {
		t.Fatalf("the first claim = %v, %v; want taken", first, err)
	}

	claimed, err := claims.Claim(t.Context(), 7)
	if err != nil || claimed {
		t.Fatalf("the second claim = %v, %v; want refused", claimed, err)
	}

	if err := watcher.Flush(); err != nil {
		t.Fatal(err)
	}

	t.Logf("bus API requests seen=%d", requests.Load())

	if n := reads.Load(); n != 0 {
		t.Errorf("a refused claim read the key back %d times; a redelivery would add a read", n)
	}
}
