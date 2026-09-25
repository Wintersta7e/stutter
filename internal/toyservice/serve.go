package toyservice

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/Wintersta7e/stutter/internal/toy"
	"github.com/Wintersta7e/stutter/internal/toyservice/line"
	"github.com/Wintersta7e/stutter/internal/toyservice/streamjob"
)

// ordersSubjects captures every corpus subject.
const ordersSubjects = "orders.>"

// Waits the service applies to itself.
const (
	fetchWait      = 5 * time.Second
	httpTimeout    = 10 * time.Second
	startupDialMax = 5 * time.Second
	// greetingWait outlasts a proxy's wait for a silent server's first byte: the proxy, not the
	// service giving up, ends the wait.
	greetingWait   = 10 * time.Second
	streamPoll     = 200 * time.Millisecond
	retryPause     = 100 * time.Millisecond
	jitterMillis   = 1000
	sharedFileMode = 0o600
	smtpPort       = "25"
)

var (
	// errMonitor means the bus's monitoring endpoint did not answer like a NATS server.
	errMonitor = errors.New("the bus monitor did not answer like a NATS server")
	// errNoStream means the stream the service looks up does not exist.
	errNoStream = errors.New("the stream does not exist")
)

// ExitError is an exit a knob asked for: the service ends with Code.
type ExitError struct {
	// When is the knob's moment.
	When string
	// Code is the exit code.
	Code int
}

func (e *ExitError) Error() string {
	return fmt.Sprintf("exiting at %s as TOY_EXIT_AT asks, code %d", e.When, e.Code)
}

// Config is the service's environment.
//
// Field order is dictated by govet's fieldalignment check, not by reading order.
type Config struct {
	// HTTP is the client for every external call; nil builds one. A test supplies its own.
	HTTP *http.Client
	// Log receives the service's log; nil is slog's default. Nothing logged carries a value from
	// the environment.
	Log          *slog.Logger
	NATSURL      string
	MonitorURL   string
	DatabaseURL  string
	Database2URL string
	LineAddr     string
	LineData     string
	RatesURL     string
	StockURL     string
	RegistryURL  string
	Stream       string
	SharedDir    string
	Job          streamjob.Config
	Line         line.Options
	Knobs        Knobs
}

// ConfigFromEnv reads the service's environment. A knob that does not parse is named in the error;
// its value never is.
func ConfigFromEnv(getenv func(string) string) (Config, error) {
	s, err := readKnobs(getenv)
	if err != nil {
		return Config{}, err
	}

	cfg := Config{
		NATSURL: getenv("NATS_URL"), MonitorURL: getenv("MONITOR_URL"), DatabaseURL: getenv("DATABASE_URL"),
		Database2URL: getenv("DATABASE2_URL"), LineAddr: getenv("LINE_ADDR"), LineData: getenv("LINE_DATA"),
		RatesURL: getenv("RATES_URL"), StockURL: getenv("STOCK_URL"), RegistryURL: getenv("REGISTRY_URL"),
		Stream: getenv("STREAM"), SharedDir: getenv("SHARED_DIR"), Knobs: s.knobs, Line: s.line, Job: s.job,
	}

	cfg.Job.NATSURL, cfg.Job.Stream = cfg.NATSURL, cfg.Stream

	// A DSN may reach the service only in a mounted file, where no environment scan can read it.
	if path := getenv("DATABASE_URL_FILE"); cfg.DatabaseURL == "" && path != "" {
		content, err := os.ReadFile(path)
		if err != nil {
			return Config{}, fmt.Errorf("%w: DATABASE_URL_FILE cannot be read", errKnob)
		}

		cfg.DatabaseURL = strings.TrimSpace(string(content))
	}

	return cfg, nil
}

// service is one Serve call's state.
type service struct {
	log        *slog.Logger
	conn       *nats.Conn
	js         jetstream.JetStream
	cfg        Config
	deliveries atomic.Int64
}

// Serve runs the service until ctx ends or a knob makes it exit: the monitor check, the bus, the
// stream, the consumers, the startup calls, then one pull loop per consumer. It never resets any
// state at startup; that is Stutter's job, and doing it here would hide a reset Stutter missed.
func Serve(ctx context.Context, cfg Config) error {
	s := &service{cfg: cfg, log: cfg.Log}
	if s.log == nil {
		s.log = slog.Default()
	}

	if cfg.Knobs.ExitAt.When == "startup" {
		return s.exit("startup")
	}

	if err := sleep(ctx, cfg.Knobs.FirstBusDelay); err != nil {
		return err
	}

	if err := checkMonitor(ctx, cfg.client(), cfg.MonitorURL); err != nil {
		return err
	}

	if err := s.connect(); err != nil {
		return err
	}

	defer s.conn.Close()

	return s.run(ctx)
}

// run creates the stream and the consumers, makes the startup calls, and pulls.
func (s *service) run(ctx context.Context) error {
	streamName, err := s.ensureStream(ctx)
	if err != nil {
		return err
	}

	claims, err := OpenClaims(ctx, s.js)
	if err != nil {
		return err
	}

	deps, closeDeps, err := s.dependencies(ctx, claims)
	defer closeDeps()

	if err != nil {
		return err
	}

	// Before any consumer exists, so a check still waiting for this start's consumers is the one a
	// never-greeting mail server's silence stops.
	s.probes(ctx)

	pulled, err := s.createConsumers(ctx, streamName)
	if err != nil {
		return err
	}

	if s.cfg.Knobs.ExitAt.When == "consumers" {
		return s.exit("consumers")
	}

	if err := s.startupCalls(ctx); err != nil {
		return err
	}

	reverse := reverseName(ctx)
	for _, d := range deps {
		d.ReverseName = reverse
	}

	s.log.Info("toy service ready", "consumers", len(pulled))

	return s.pullAll(ctx, pulled, deps)
}

// exit is the ExitError a knob asked for.
func (s *service) exit(when string) error {
	s.log.Info("exiting as TOY_EXIT_AT asks", "at", when, "code", s.cfg.Knobs.ExitCode)

	return &ExitError{When: when, Code: s.cfg.Knobs.ExitCode}
}

// connect opens the bus connection and its JetStream context.
func (s *service) connect() error {
	conn, err := nats.Connect(s.cfg.NATSURL)
	if err != nil {
		return fmt.Errorf("connect to the bus: %w", err)
	}

	js, err := jetstream.New(conn)
	if err != nil {
		conn.Close()

		return fmt.Errorf("open jetstream: %w", err)
	}

	s.conn, s.js = conn, js

	return nil
}

// sleep waits d, or until ctx ends.
func sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}

	select {
	case <-time.After(d):
		return nil
	case <-ctx.Done():
		return fmt.Errorf("waiting %v: %w", d, ctx.Err())
	}
}

// client returns the HTTP client for external calls.
func (c Config) client() *http.Client {
	if c.HTTP != nil {
		return c.HTTP
	}

	return &http.Client{Timeout: httpTimeout}
}

// guardClient returns httpguard's client: the shared one, or one that trusts nothing when
// TOY_OWN_TRUST asks, the way a client with its own certificate pool behaves.
func (c Config) guardClient() *http.Client {
	if !c.Knobs.OwnTrust {
		return c.client()
	}

	transport, ok := http.DefaultTransport.(*http.Transport)
	if !ok {
		return c.client()
	}

	transport = transport.Clone()
	transport.TLSClientConfig = &tls.Config{RootCAs: x509.NewCertPool(), MinVersion: tls.VersionTLS12}

	return &http.Client{Transport: transport, Timeout: httpTimeout}
}

// checkMonitor asks the bus's monitoring endpoint for its server identity, the way a service
// confirms it reached a NATS server before trusting it.
func checkMonitor(ctx context.Context, client *http.Client, monitor string) error {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, monitor, http.NoBody)
	if err != nil {
		return fmt.Errorf("%w: the monitor URL does not parse", errMonitor)
	}

	response, err := client.Do(request)
	if err != nil {
		return fmt.Errorf("%w: %s", errMonitor, scrub(err))
	}

	defer func() { _ = response.Body.Close() }()

	var varz struct {
		ServerID string `json:"server_id"`
	}

	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("%w: status %d", errMonitor, response.StatusCode)
	}

	if err := json.NewDecoder(io.LimitReader(response.Body, maxReply)).Decode(&varz); err != nil ||
		varz.ServerID == "" {
		return fmt.Errorf("%w: no server_id", errMonitor)
	}

	return nil
}

// scrub is an error's text without the URL an HTTP client error repeats: a URL can carry a value
// from the environment.
func scrub(err error) string {
	if urlErr, ok := errors.AsType[*url.Error](err); ok {
		return urlErr.Op + ": " + scrub(urlErr.Err)
	}

	return err.Error()
}

// streamConfig is the stream the service creates, per TOY_STREAM_MODE and TOY_STREAM_EXTRA.
func (c Config) streamConfig() jetstream.StreamConfig {
	config := jetstream.StreamConfig{
		Name: c.Stream, Subjects: []string{ordersSubjects}, Storage: jetstream.FileStorage,
		MaxMsgs: c.Knobs.StreamMaxMsgs,
	}

	if c.Knobs.StreamMode == StreamOther {
		config.Name = "OTHER"
	}

	switch c.Knobs.StreamExtra {
	case "republish":
		config.RePublish = &jetstream.RePublish{Source: ordersSubjects, Destination: "republished.>"}
	case "transform":
		config.SubjectTransform = &jetstream.SubjectTransformConfig{Source: ordersSubjects, Destination: "moved.>"}
	case "noack":
		config.NoAck = true
	case "mirror":
		config.Subjects = nil
		config.Mirror = &jetstream.StreamSource{Name: c.Stream + "_ORIGIN"}
	default:
	}

	return config
}

// ensureStream comes by the stream per TOY_STREAM_MODE and returns the name consumers go on.
func (s *service) ensureStream(ctx context.Context) (string, error) {
	config := s.cfg.streamConfig()

	switch s.cfg.Knobs.StreamMode {
	case StreamLookup:
		if _, err := s.js.Stream(ctx, config.Name); err != nil {
			return "", fmt.Errorf("%w: look up the stream: %w", errNoStream, err)
		}
	case StreamWait:
		if err := s.awaitStream(ctx, config.Name); err != nil {
			return "", err
		}
	default:
		if _, err := s.js.CreateStream(ctx, config); err != nil {
			return "", fmt.Errorf("create the stream: %w", err)
		}
	}

	consumerStream := s.cfg.Knobs.ConsumerStream
	if consumerStream == "" || consumerStream == config.Name {
		return config.Name, nil
	}

	if _, err := s.js.CreateStream(ctx, jetstream.StreamConfig{
		Name: consumerStream, Subjects: []string{strings.ToLower(consumerStream) + ".>"},
		Storage: jetstream.FileStorage,
	}); err != nil {
		return "", fmt.Errorf("create the consumers' stream: %w", err)
	}

	return consumerStream, nil
}

// awaitStream polls until the stream exists.
func (s *service) awaitStream(ctx context.Context, name string) error {
	for {
		_, err := s.js.Stream(ctx, name)
		if err == nil {
			return nil
		}

		if !errors.Is(err, jetstream.ErrStreamNotFound) {
			return fmt.Errorf("wait for the stream: %w", err)
		}

		if err := sleep(ctx, streamPoll); err != nil {
			return err
		}
	}
}

// selected are the consumers TOY_CONSUMERS selects.
func (c Config) selected() []Consumer {
	all := Consumers()
	if c.Knobs.Consumers == nil {
		return all
	}

	var out []Consumer

	for _, consumer := range all {
		for _, name := range c.Knobs.Consumers {
			if consumer.Name == name {
				out = append(out, consumer)
			}
		}
	}

	return out
}

// pulledConsumer is a created consumer and its handle.
type pulledConsumer struct {
	handle   jetstream.Consumer
	consumer Consumer
}

// createConsumers creates each selected consumer exactly once. It never re-creates one: a re-create
// would undo the rewrite Stutter applies to scope a run.
func (s *service) createConsumers(ctx context.Context, streamName string) ([]pulledConsumer, error) {
	pulled := make([]pulledConsumer, 0, len(Consumers()))

	for _, c := range s.cfg.selected() {
		config := c.Config(s.cfg.Knobs)

		if streamName != s.cfg.streamConfig().Name {
			config.FilterSubject = strings.ToLower(streamName) + "." + strings.TrimPrefix(c.Subject, "orders.")
		}

		if s.cfg.Knobs.VaryAckWait {
			config.BackOff = jitter(config.BackOff)
		}

		handle, err := s.js.CreateOrUpdateConsumer(ctx, streamName, config)
		if err != nil {
			return nil, fmt.Errorf("create consumer %s: %w", c.Name, err)
		}

		pulled = append(pulled, pulledConsumer{handle: handle, consumer: c})
	}

	return pulled, nil
}

// jitter adds up to a second to each entry, from crypto/rand, so every start's schedule differs.
func jitter(backOff []time.Duration) []time.Duration {
	out := make([]time.Duration, len(backOff))

	for i, d := range backOff {
		var raw [8]byte

		_, _ = rand.Read(raw[:]) // crypto/rand.Read never returns an error.

		out[i] = d + time.Duration(binary.BigEndian.Uint64(raw[:])%jitterMillis)*time.Millisecond
	}

	return out
}

// dependencies opens each selected consumer's connections. The returned func closes them all.
func (s *service) dependencies(ctx context.Context, claims *Claims) (map[string]*Deps, func(), error) {
	var closers []func()

	closeAll := func() {
		for _, c := range closers {
			c()
		}
	}

	deps := map[string]*Deps{}

	for _, c := range s.cfg.selected() {
		d := &Deps{
			Line: s.cfg.LineAddr, RatesURL: s.cfg.RatesURL, StockURL: s.cfg.StockURL, Knobs: s.cfg.Knobs,
			HTTP: s.cfg.client(), Claims: claims,
		}

		if c.Name == "httpguard" {
			d.HTTP = s.cfg.guardClient()
		}

		pg, err := openDatabase(ctx, s.cfg.DatabaseURL, &closers)
		if err != nil {
			return nil, closeAll, err
		}

		d.PG = pg

		if err := s.extraDependencies(ctx, c.Name, d, &closers); err != nil {
			return nil, closeAll, err
		}

		deps[c.Name] = d
	}

	return deps, closeAll, nil
}

// extraDependencies opens what one consumer alone needs: the yardstick's own connection for
// kvguard, the second database for planted.
func (s *service) extraDependencies(ctx context.Context, name string, d *Deps, closers *[]func()) error {
	switch {
	case name == "kvguard":
		yardstick, err := toy.Connect(ctx, s.cfg.DatabaseURL)
		if err != nil {
			return fmt.Errorf("connect the guarded consumer: %w", err)
		}

		d.Toy = yardstick

		*closers = append(*closers, func() { yardstick.Close(context.WithoutCancel(ctx)) })
	case name == "planted" && s.cfg.Knobs.SecondDB:
		pg2, err := openDatabase(ctx, s.cfg.Database2URL, closers)
		if err != nil {
			return err
		}

		d.PG2 = pg2
	default:
	}

	return nil
}

// openDatabase opens one connection, and registers its close.
func openDatabase(ctx context.Context, dsn string, closers *[]func()) (*pgx.Conn, error) {
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("connect to the database: %w", err)
	}

	*closers = append(*closers, func() { _ = conn.Close(context.WithoutCancel(ctx)) })

	return conn, nil
}

// startupCalls are the calls a service makes once it is up: the variant probes, the registry
// announcement, and the shared-directory write.
func (s *service) startupCalls(ctx context.Context) error {
	if err := s.startupExtras(ctx); err != nil {
		return err
	}

	s.register(ctx)
	s.writeShared()

	return nil
}

// startupExtras are the knobs' startup behaviours.
func (s *service) startupExtras(ctx context.Context) error {
	k := s.cfg.Knobs

	if k.CoreSub != "" {
		if _, err := s.conn.Subscribe(k.CoreSub, func(*nats.Msg) {}); err != nil {
			return fmt.Errorf("subscribe: %w", err)
		}
	}

	if k.PublishAtStart {
		// Under a fixed message ID, so a corpus message carrying the same ID is a duplicate.
		_, err := s.js.Publish(ctx, "orders.startup", []byte(`{"order_id":"startup"}`),
			jetstream.WithMsgID("toy-startup"))
		s.log.Info("published at startup", "failed", err != nil)
	}

	if k.BadJSRequest {
		_, err := s.js.Stream(ctx, "TOY_NO_SUCH_STREAM")
		s.log.Info("made a request the bus refuses", "refused", err != nil)
	}

	if k.DialLineAtStart {
		if err := line.Probe(ctx, s.cfg.LineAddr); err != nil {
			return fmt.Errorf("the line dependency is not answering at startup: %w", err)
		}
	}

	return nil
}

// probes are the network knobs whose outcome is only logged: a mail server's greeting, an SRV
// lookup, an MX lookup and the dial that follows it.
func (s *service) probes(ctx context.Context) {
	k := s.cfg.Knobs

	if k.SMTPAddr != "" {
		s.log.Info("mail server greeting", "received", greeting(ctx, k.SMTPAddr))
	}

	if k.SRVLookup != "" {
		_, records, err := net.DefaultResolver.LookupSRV(ctx, "", "", k.SRVLookup)
		s.log.Info("srv lookup", "records", len(records), "failed", err != nil)
	}

	if k.MXLookup != "" {
		records, err := net.DefaultResolver.LookupMX(ctx, k.MXLookup)
		s.log.Info("mx lookup", "records", len(records), "failed", err != nil)

		// With no MX record the domain is its own mail server (RFC 5321, section 5.1).
		host := k.MXLookup
		if err == nil && len(records) > 0 {
			host = strings.TrimSuffix(records[0].Host, ".")
		}

		s.log.Info("mail server greeting", "received", greeting(ctx, net.JoinHostPort(host, smtpPort)))
	}
}

// greeting dials addr and reports whether a server-first greeting line arrived.
func greeting(ctx context.Context, addr string) bool {
	ctx, cancel := context.WithTimeout(ctx, greetingWait)
	defer cancel()

	var dialer net.Dialer

	conn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return false
	}

	defer func() { _ = conn.Close() }()

	if conn.SetReadDeadline(time.Now().Add(greetingWait)) != nil {
		return false
	}

	_, err = bufio.NewReader(conn).ReadString('\n')

	return err == nil
}

// register announces the start to the registry with a body unique to this start. A failure is
// logged and tolerated.
func (s *service) register(ctx context.Context) {
	id := make([]byte, 16) //nolint:mnd // a version 4 UUID is 16 bytes.
	_, _ = rand.Read(id)   // crypto/rand.Read never returns an error.

	id[6] = (id[6] & 0x0f) | 0x40 //nolint:mnd // RFC 4122: the version nibble.
	id[8] = (id[8] & 0x3f) | 0x80 //nolint:mnd // RFC 4122: the variant bits.

	encoded := hex.EncodeToString(id)
	body := fmt.Sprintf(`{"start":"%s-%s-%s-%s-%s"}`, encoded[0:8], encoded[8:12], encoded[12:16], encoded[16:20],
		encoded[20:32])

	request, err := http.NewRequestWithContext(ctx, http.MethodPost, s.cfg.RegistryURL+"/v1/starts",
		strings.NewReader(body))
	if err != nil {
		s.log.Warn("registry request does not build")

		return
	}

	request.Header.Set("Content-Type", "application/json")

	response, err := s.cfg.client().Do(request)
	if err != nil {
		s.log.Warn("registry call failed", "error", scrub(err))

		return
	}

	_ = response.Body.Close()

	s.log.Info("registered the start", "status", response.StatusCode)
}

// writeShared writes one file into the shared directory; a read-only mount is logged and tolerated.
func (s *service) writeShared() {
	if s.cfg.SharedDir == "" {
		return
	}

	err := os.WriteFile(filepath.Join(s.cfg.SharedDir, "written-by-service"), []byte("written\n"), sharedFileMode)
	s.log.Info("shared directory write", "failed", err != nil)
}

// reverseName is the name the service's own address resolves back to, or empty when none does.
func reverseName(ctx context.Context) string {
	ctx, cancel := context.WithTimeout(ctx, startupDialMax)
	defer cancel()

	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return ""
	}

	for _, addr := range addrs {
		ipnet, ok := addr.(*net.IPNet)
		if !ok || ipnet.IP.To4() == nil || ipnet.IP.IsLoopback() {
			continue
		}

		names, err := net.DefaultResolver.LookupAddr(ctx, ipnet.IP.String())
		if err != nil || len(names) == 0 {
			return ""
		}

		return strings.TrimSuffix(names[0], ".")
	}

	return ""
}

// pullAll runs one pull loop per consumer until ctx ends or a loop ends the service. An exit returns
// at once, without waiting out the other loops' fetches: a service that exits does so when it
// decides to.
func (s *service) pullAll(ctx context.Context, pulled []pulledConsumer, deps map[string]*Deps) error {
	// A service that consumes nothing still runs until it is stopped.
	if len(pulled) == 0 {
		<-ctx.Done()

		return nil
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	ended := make(chan error, len(pulled))
	finished := make(chan struct{})

	var wg sync.WaitGroup

	for _, p := range pulled {
		wg.Go(func() {
			if err := s.pull(ctx, p, deps[p.consumer.Name]); err != nil {
				ended <- err
			}
		})
	}

	go func() {
		wg.Wait()
		close(finished)
	}()

	select {
	case err := <-ended:
		return err
	case <-finished:
		select {
		case err := <-ended:
			return err
		default:
			return nil
		}
	}
}

// pull fetches one message at a time for one consumer.
func (s *service) pull(ctx context.Context, p pulledConsumer, deps *Deps) error {
	for ctx.Err() == nil {
		batch, err := p.handle.Fetch(1, jetstream.FetchMaxWait(fetchWait))
		if err != nil {
			s.log.Warn("fetch failed", "consumer", p.consumer.Name, "error", err.Error())

			_ = sleep(ctx, retryPause) //nolint:errcheck // a cancelled pause ends the loop above.

			continue
		}

		for msg := range batch.Messages() {
			if err := s.deliver(ctx, p.consumer, msg, deps); err != nil {
				return err
			}
		}
	}

	return nil
}

// deliver hands one message to its handler and acknowledges it on success; a handler error leaves
// it unacknowledged, for the bus to redeliver.
func (s *service) deliver(ctx context.Context, c Consumer, msg jetstream.Msg, deps *Deps) error {
	meta, err := msg.Metadata()
	if err != nil {
		return fmt.Errorf("read a delivery's metadata: %w", err)
	}

	n := int(s.deliveries.Add(1))
	k := s.cfg.Knobs

	if err := s.exitBefore(n, msg); err != nil {
		return err
	}

	if done := s.variant(ctx, c, msg); done {
		return nil
	}

	d := Delivery{
		Header:       msg.Headers(),
		Payload:      msg.Data(),
		Seq:          meta.Sequence.Stream,
		NumDelivered: meta.NumDelivered,
	}
	if !s.handled(ctx, c, d, deps) {
		return nil
	}

	if k.Nondeterministic == c.Name {
		s.nondeterministic(ctx, deps)
	}

	// The n-th delivery's work is done and its message is not: the exit lands between the two.
	if k.ExitAt.When == "delivery" && n == k.ExitAt.N {
		return s.exit(fmt.Sprintf("delivery %d", n))
	}

	if err := msg.Ack(); err != nil {
		s.log.Warn("ack failed", "consumer", c.Name)
	}

	if k.ExitAt.When == "done" && n == k.ExitAt.N {
		return s.exit(fmt.Sprintf("done %d", n))
	}

	return nil
}

// exitBefore is the exit a knob asks for before the n-th delivery is handled, if any.
func (s *service) exitBefore(n int, msg jetstream.Msg) error {
	k := s.cfg.Knobs

	if n == 1 && k.ExitFirst != "" && strings.Contains(string(msg.Data()), `"`+k.ExitFirst+`"`) {
		return s.exit("first delivery " + k.ExitFirst)
	}

	return nil
}

// handled runs the handler and reports whether it succeeded. A failed delivery is left
// unacknowledged, for the bus to redeliver.
func (s *service) handled(ctx context.Context, c Consumer, d Delivery, deps *Deps) bool {
	err := c.Handle(ctx, d, deps)
	if err != nil {
		s.log.Warn("handler failed", "consumer", c.Name, "delivered", d.NumDelivered, "error", scrub(err))
	}

	return err == nil
}

// variant applies the per-consumer knobs that replace or precede handling, and reports whether the
// delivery is finished.
func (s *service) variant(ctx context.Context, c Consumer, msg jetstream.Msg) bool {
	k := s.cfg.Knobs

	if k.Republish == c.Name {
		if err := s.conn.Publish(msg.Subject(), msg.Data()); err != nil {
			s.log.Warn("republish failed", "consumer", c.Name)
		}
	}

	switch c.Name {
	case k.Term:
		if err := msg.Term(); err != nil {
			s.log.Warn("term failed", "consumer", c.Name)
		}

		return true
	case k.Hang:
		<-ctx.Done()

		return true
	default:
		return false
	}
}

// nondeterministic writes a value from crypto/rand, which no two runs share.
func (s *service) nondeterministic(ctx context.Context, deps *Deps) {
	var raw [4]byte

	_, _ = rand.Read(raw[:]) // crypto/rand.Read never returns an error.

	if _, err := deps.PG.Exec(ctx, `INSERT INTO toy.movements (sku, delta) VALUES ('RANDOM', $1)`,
		int32(binary.BigEndian.Uint32(raw[:])>>1)); err != nil {
		s.log.Warn("the random write failed")
	}
}
