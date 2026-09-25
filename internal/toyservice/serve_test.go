package toyservice_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go"

	"github.com/Wintersta7e/stutter/internal/toy"
	"github.com/Wintersta7e/stutter/internal/toyservice"
)

// uuidV4 is a version 4 UUID.
var uuidV4 = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

// syncBuffer is a log sink the service's goroutines write concurrently.
type syncBuffer struct {
	buf bytes.Buffer
	mu  sync.Mutex
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.String()
}

// registry counts the start announcements it receives and keeps their bodies.
type registry struct {
	bodies []string
	mu     sync.Mutex
}

func (r *registry) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	body, err := io.ReadAll(req.Body)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)

		return
	}

	if req.Method == http.MethodPost && strings.HasSuffix(req.URL.Path, "/v1/starts") {
		r.mu.Lock()
		r.bodies = append(r.bodies, string(body))
		r.mu.Unlock()
	}

	w.WriteHeader(http.StatusAccepted)
}

func (r *registry) posts() []string {
	r.mu.Lock()
	defer r.mu.Unlock()

	return append([]string(nil), r.bodies...)
}

// serviceRig is a toy service started in process against real dependencies.
type serviceRig struct {
	registry *registry
	log      *syncBuffer
	creates  *atomic.Int32
	nc       *nats.Conn
	dsn      string
	cfg      toyservice.Config
}

// newServiceRig stands up a bus with monitoring, a migrated database, a line server, the external
// services and a registry, and a Config that reaches them. marker is placed inside every value that
// can carry it without changing what it names.
func newServiceRig(t *testing.T, marker string) *serviceRig {
	t.Helper()

	dsn := scratchDatabase(t)
	bus := embeddedBus(t)

	nc, err := nats.Connect(bus.ClientURL())
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(nc.Close)

	creates := &atomic.Int32{}

	if _, err := nc.Subscribe("$JS.API.CONSUMER.>", func(m *nats.Msg) {
		if strings.Contains(m.Subject, ".CREATE.") {
			creates.Add(1)
		}
	}); err != nil {
		t.Fatal(err)
	}

	reg := &registry{}
	registryServer := httptest.NewServer(reg)
	t.Cleanup(registryServer.Close)

	logs := &syncBuffer{}
	shared := filepath.Join(t.TempDir(), marker)

	cfg := toyservice.Config{
		HTTP:        externals(t),
		Log:         slog.New(slog.NewTextHandler(logs, nil)),
		NATSURL:     bus.ClientURL(),
		MonitorURL:  fmt.Sprintf("http://%s/varz?caller=%s", bus.MonitorAddr(), marker),
		DatabaseURL: withParam(dsn, "application_name", marker),
		LineAddr:    lineServer(t),
		RatesURL:    "https://rates.example.test/" + marker,
		StockURL:    "http://stock.example.test/" + marker,
		RegistryURL: registryServer.URL + "/" + marker,
		Stream:      "ORDERS",
		SharedDir:   shared,
		Knobs:       toyservice.Knobs{StreamMode: toyservice.StreamCreate, ExitCode: 7},
	}

	return &serviceRig{cfg: cfg, dsn: dsn, registry: reg, log: logs, creates: creates, nc: nc}
}

// withParam adds a query parameter to a DSN.
func withParam(dsn, key, value string) string {
	separator := "?"
	if strings.Contains(dsn, "?") {
		separator = "&"
	}

	return dsn + separator + key + "=" + value
}

// start runs Serve until the test ends and returns the channel its result arrives on.
func (r *serviceRig) start(t *testing.T) <-chan error {
	t.Helper()

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	finished := make(chan struct{})

	go func() {
		defer close(finished)

		done <- toyservice.Serve(ctx, r.cfg)
	}()

	t.Cleanup(func() {
		cancel()
		<-finished
	})

	return done
}

// publish sends one corpus message into the stream once the service created it.
func (r *serviceRig) publish(t *testing.T, subject string, payload []byte, header nats.Header) {
	t.Helper()

	msg := &nats.Msg{Subject: subject, Data: payload, Header: header}

	deadline := time.Now().Add(20 * time.Second)

	for {
		_, err := r.nc.RequestMsg(msg, time.Second)
		if err == nil {
			return
		}

		if time.Now().After(deadline) {
			t.Fatalf("publish %s: %v", subject, err)
		}

		time.Sleep(100 * time.Millisecond)
	}
}

// oneRow waits until a count query returns 1, reading directly.
func oneRow(t *testing.T, dsn, query string) {
	t.Helper()

	conn, err := pgx.Connect(t.Context(), dsn)
	if err != nil {
		t.Fatal(err)
	}

	defer func() { _ = conn.Close(context.WithoutCancel(t.Context())) }()

	deadline := time.Now().Add(30 * time.Second)

	var got int

	for time.Now().Before(deadline) {
		if err := conn.QueryRow(t.Context(), query).Scan(&got); err != nil {
			t.Fatalf("%s: %v", query, err)
		}

		if got == 1 {
			return
		}

		time.Sleep(100 * time.Millisecond)
	}

	t.Errorf("%s = %d, want 1", query, got)
}

// feed publishes the five corpus payloads and waits until each handled one wrote its rows.
func (r *serviceRig) feed(t *testing.T) {
	t.Helper()

	r.publish(t, "orders.rmw", order(t, "ord-rmw-1", "SKU-RMW", 2), nil)
	r.publish(t, "orders.set", order(t, "ord-set-1", "SKU-SET", 5), nil)
	r.publish(t, "orders.claim", order(t, "ord-claim-1", "SKU-CLAIM", 3), nil)
	r.publish(t, "orders.quote", order(t, "ord-quote-1", "SKU-QUOTE", 1), nil)
	r.publish(t, "orders.keyed", order(t, "ord-keyed-1", "SKU-KEYED", 1),
		nats.Header{"Idempotency-Key": []string{"ord-keyed-1"}})

	oneRow(t, r.dsn, `SELECT count(*) FROM toy.movements WHERE counter IS NOT NULL`)
	oneRow(t, r.dsn, `SELECT count(*) FROM toy.hosts`)
	oneRow(t, r.dsn, fmt.Sprintf(`SELECT count(*) FROM toy.stock WHERE sku = 'SKU-CLAIM' AND qty = %d`,
		toy.StartingQty-3))
	oneRow(t, r.dsn, `SELECT count(*) FROM toy.quotes`)
	oneRow(t, r.dsn, `SELECT count(*) FROM toy.dedupe`)
}

func TestServeStartsEveryConsumerAndHandlesItsMessage(t *testing.T) {
	t.Parallel()

	r := newServiceRig(t, "m")
	r.start(t)
	r.feed(t)

	if n := r.creates.Load(); n != 6 {
		t.Errorf("consumer-create requests = %d, want exactly 6", n)
	}

	posts := r.registry.posts()
	if len(posts) != 1 {
		t.Fatalf("the registry saw %d announcements, want 1", len(posts))
	}

	var body struct {
		Start string `json:"start"`
	}

	if err := json.Unmarshal([]byte(posts[0]), &body); err != nil || !uuidV4.MatchString(body.Start) {
		t.Errorf("the announcement %q does not carry a v4 UUID (%v)", posts[0], err)
	}
}

func TestServeExitsWhenTheMonitorIsDown(t *testing.T) {
	t.Parallel()

	r := newServiceRig(t, "m")

	var config net.ListenConfig

	closed, err := config.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	r.cfg.MonitorURL = "http://" + closed.Addr().String() + "/varz"
	_ = closed.Close()

	select {
	case err := <-r.start(t):
		if err == nil {
			t.Fatal("Serve() with no monitor returned nil, want an error")
		}
	case <-time.After(20 * time.Second):
		t.Fatal("Serve() kept running with no monitor")
	}

	if n := r.creates.Load(); n != 0 {
		t.Errorf("the service created %d consumers before its monitor check failed", n)
	}
}

func TestServeNeverLogsAnEnvironmentValue(t *testing.T) {
	t.Parallel()

	const sentinel = "sentinel9b41e0c7"

	r := newServiceRig(t, sentinel)
	r.cfg.Knobs.CallSibling = "http://stock.example.test/" + sentinel + "/v1/sibling"
	r.start(t)
	r.feed(t)

	logged := r.log.String()

	records := strings.Count(logged, "\n")
	t.Logf("log records=%d", records)

	if records == 0 {
		t.Fatal("the service logged nothing, so nothing was scanned")
	}

	if hits := strings.Count(logged, sentinel); hits != 0 {
		t.Errorf("the log carries an environment value %d times:\n%s", hits, logged)
	}
}

func TestServeDoesNoStartupReset(t *testing.T) {
	t.Parallel()

	r := newServiceRig(t, "m")

	conn, err := pgx.Connect(t.Context(), r.dsn)
	if err != nil {
		t.Fatal(err)
	}

	defer func() { _ = conn.Close(context.WithoutCancel(t.Context())) }()

	if _, err = conn.Exec(t.Context(), `INSERT INTO toy.movements (sku, delta) VALUES ('BEFORE', 1)`); err != nil {
		t.Fatal(err)
	}

	guard, err := toyservice.OpenClaims(t.Context(), jetStream(t, r.cfg.NATSURL))
	if err != nil {
		t.Fatal(err)
	}

	claimedBefore, err := guard.Claim(t.Context(), 99)
	if err != nil || !claimedBefore {
		t.Fatalf("claim before the start = %v, %v", claimedBefore, err)
	}

	r.start(t)
	r.feed(t)

	oneRow(t, r.dsn, `SELECT count(*) FROM toy.movements WHERE sku = 'BEFORE'`)

	claimed, err := guard.Claim(t.Context(), 99)
	if err != nil {
		t.Fatal(err)
	}

	if claimed {
		t.Error("the claim taken before the start was gone after it: the service reset its guard")
	}
}

func TestServeWithNoConsumerKeepsRunning(t *testing.T) {
	t.Parallel()

	r := newServiceRig(t, "m")
	r.cfg.Knobs.Consumers = []string{}

	select {
	case err := <-r.start(t):
		t.Fatalf("Serve() with no consumer returned %v, want it to run until stopped", err)
	case <-time.After(3 * time.Second):
	}
}
